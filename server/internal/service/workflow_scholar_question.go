package service

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

var (
	ErrScholarQuestionPaused  = errors.New("Scholar graph question target is temporarily paused")
	ErrScholarQuestionMissing = errors.New("Scholar graph question has no existing native task")
)

func IsScholarQuestionTask(task db.AgentTaskQueue) bool {
	return task.TriggerEvidenceKind.Valid && task.TriggerEvidenceKind.String == ScholarQuestionTaskKind
}

func scholarQuestionTaskBinding(task db.AgentTaskQueue) (scholarQuestionTaskEvidence, error) {
	var stored struct {
		Evidence scholarQuestionTaskEvidence `json:"scholar_graph_question_evidence"`
	}
	if !IsScholarQuestionTask(task) || !sameUUID(task.ID, task.TriggerEvidenceRefID) ||
		task.TriggerCommentID.Valid || task.WorkflowNodeID.Valid || task.WorkflowAttemptID.Valid ||
		task.WorkflowClaimEpoch.Valid || task.ChatSessionID.Valid ||
		json.Unmarshal(task.Context, &stored) != nil || !stored.Evidence.scholarQuestionBinding.valid() ||
		!scholarGateDigest.MatchString(stored.Evidence.AuthorizationDigest) ||
		stored.Evidence.ApplicationID != util.UUIDToString(task.ID) ||
		stored.Evidence.AgentID != util.UUIDToString(task.AgentID) ||
		stored.Evidence.Target.IssueID != util.UUIDToString(task.IssueID) {
		return scholarQuestionTaskEvidence{}, ErrScholarQuestionUnauthorized
	}
	return stored.Evidence, nil
}

func ScholarQuestionClaimLocator(task db.AgentTaskQueue) (ScholarQuestionLocator, string, string, error) {
	evidence, err := scholarQuestionTaskBinding(task)
	if err != nil {
		return ScholarQuestionLocator{}, "", "", err
	}
	return ScholarQuestionLocator{
		Transport: "graph", QuestionID: evidence.QuestionID, ApplicationID: evidence.ApplicationID,
		IssueID: evidence.Target.IssueID, TaskID: evidence.ApplicationID,
		WorkspaceID: evidence.Target.WorkspaceID,
	}, evidence.Target.PredecessorCommit, evidence.Target.ReviewedPath, nil
}

func lockScholarQuestionTarget(ctx context.Context, q *db.Queries, target scholarGateTarget) error {
	runID := util.MustParseUUID(target.RunID)
	workspaceID := util.MustParseUUID(target.WorkspaceID)
	nodeID := util.MustParseUUID(target.NodeID)
	run, err := q.GetWorkflowRunInWorkspace(ctx, db.GetWorkflowRunInWorkspaceParams{
		ID: runID, WorkspaceID: workspaceID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrScholarQuestionObsolete
	}
	if err != nil {
		return err
	}
	node, err := q.GetWorkflowNode(ctx, nodeID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrScholarQuestionObsolete
	}
	if err != nil {
		return err
	}
	if validateScholarGateBinding(run, node, scholarGateAuthorization{Target: target}) != nil ||
		node.State != "waiting_human" || node.ClaimEpoch != *target.ClaimEpoch {
		return ErrScholarQuestionObsolete
	}
	if run.Status == "paused" {
		return ErrScholarQuestionPaused
	}
	if run.Status != "running" {
		return ErrScholarQuestionObsolete
	}
	predecessor, err := q.GetWorkflowHumanGateDependencyResult(ctx, nodeID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrScholarQuestionObsolete
	}
	if err != nil {
		return err
	}
	if predecessor.CanonicalCommit != target.PredecessorCommit ||
		scholarWireArtifactDigest(predecessor.ArtifactDigest) != target.PredecessorArtifactDigest {
		return ErrScholarQuestionObsolete
	}
	return nil
}

func (s *WorkflowService) DispatchScholarQuestion(
	ctx context.Context, workspaceID, runID, nodeID pgtype.UUID, actorID string, envelope ScholarGateEnvelope,
	observationOnly bool,
) (ScholarQuestionReceipt, error) {
	var receipt ScholarQuestionReceipt
	bridgeMember := os.Getenv("MULTICA_SCHOLAR_GATE_BRIDGE_MEMBER_ID")
	if !canonicalScholarGateID(bridgeMember) || bridgeMember != actorID {
		return receipt, ErrScholarQuestionUnauthorized
	}
	key, err := base64.RawURLEncoding.Strict().DecodeString(os.Getenv("MULTICA_SCHOLAR_GATE_PUBLIC_KEY"))
	if err != nil {
		return receipt, ErrScholarQuestionUnauthorized
	}
	evidence, err := verifyScholarQuestionEnvelope(envelope, ed25519.PublicKey(key))
	if err != nil {
		return receipt, err
	}
	target := evidence.Target
	if target.WorkspaceID != util.UUIDToString(workspaceID) ||
		target.RunID != util.UUIDToString(runID) || target.NodeID != util.UUIDToString(nodeID) {
		return receipt, ErrScholarQuestionUnauthorized
	}
	if s.TxStarter == nil {
		return receipt, errors.New("Scholar question requires a workflow transaction")
	}
	err = s.runInTx(ctx, func(q *db.Queries) error {
		if err := q.AcquireWorkflowClaimLock(ctx); err != nil {
			return err
		}
		targetErr := lockScholarQuestionTarget(ctx, q, target)
		if targetErr != nil && !errors.Is(targetErr, ErrScholarQuestionObsolete) {
			return targetErr
		}
		disposition := "dispatched"
		task, err := q.LockScholarQuestionTask(ctx, util.MustParseUUID(evidence.ApplicationID))
		switch {
		case err == nil:
			existing, err := scholarQuestionTaskBinding(task)
			if err != nil || existing.AuthorizationDigest != evidence.AuthorizationDigest {
				return ErrScholarQuestionUnauthorized
			}
		case !errors.Is(err, pgx.ErrNoRows):
			return err
		case observationOnly:
			return ErrScholarQuestionMissing
		case targetErr == nil:
			task, err = queueScholarQuestionTask(ctx, q, evidence, workspaceID)
			if err != nil {
				return err
			}
		}
		receipt = ScholarQuestionReceipt{scholarQuestionTaskEvidence: evidence, ObservedAt: time.Now().Unix()}
		switch {
		case targetErr != nil:
			disposition = "obsolete"
		case task.Status == "completed":
			disposition = "task_completed"
		case task.Status == "failed":
			disposition = "task_failed"
		case task.Status == "cancelled":
			disposition = "task_cancelled"
		}
		if task.ID.Valid {
			id, enqueued := util.UUIDToString(task.ID), task.CreatedAt.Time.Unix()
			receipt.TaskID, receipt.DispatchedAt = &id, &enqueued
			if disposition == "dispatched" && !observationOnly {
				receipt.ObservedAt = enqueued
			}
		}
		receipt.Disposition = disposition
		receipt.EngineSignature, err = scholarQuestionSign(scholarQuestionReceiptDomain, receipt)
		return err
	})
	return receipt, err
}

func queueScholarQuestionTask(
	ctx context.Context, q *db.Queries, evidence scholarQuestionTaskEvidence, workspaceID pgtype.UUID,
) (db.AgentTaskQueue, error) {
	taskID := util.MustParseUUID(evidence.ApplicationID)
	if _, err := q.GetAgentTask(ctx, taskID); !errors.Is(err, pgx.ErrNoRows) {
		if err != nil {
			return db.AgentTaskQueue{}, err
		}
		return db.AgentTaskQueue{}, ErrScholarQuestionUnauthorized
	}
	issueID := util.MustParseUUID(evidence.Target.IssueID)
	issue, err := q.GetIssueInWorkspace(ctx, db.GetIssueInWorkspaceParams{ID: issueID, WorkspaceID: workspaceID})
	if err != nil || !sameUUID(issue.ProjectID, util.MustParseUUID(publicationProjectID)) {
		return db.AgentTaskQueue{}, ErrScholarQuestionUnauthorized
	}
	agentID := util.MustParseUUID(evidence.AgentID)
	agent, err := q.GetAgentInWorkspace(ctx, db.GetAgentInWorkspaceParams{ID: agentID, WorkspaceID: workspaceID})
	if err != nil || agent.Name != "pub-translation-lead" || agent.ArchivedAt.Valid || !agent.RuntimeID.Valid {
		return db.AgentTaskQueue{}, ErrScholarQuestionUnauthorized
	}
	runtime, err := q.GetAgentRuntime(ctx, agent.RuntimeID)
	if err != nil || !sameUUID(runtime.WorkspaceID, workspaceID) || !runtime.OwnerID.Valid {
		return db.AgentTaskQueue{}, ErrScholarQuestionUnauthorized
	}
	_, err = q.CreateAgentTask(ctx, db.CreateAgentTaskParams{
		ID: taskID, IssueID: issueID, AgentID: agentID, RuntimeID: runtime.ID,
		TriggerSummary:       pgtype.Text{String: "Scholar review question", Valid: true},
		ForceFreshSession:    pgtype.Bool{Bool: true, Valid: true},
		FreshRerun:           pgtype.Bool{Bool: true, Valid: true},
		TriggerEvidenceKind:  pgtype.Text{String: ScholarQuestionTaskKind, Valid: true},
		TriggerEvidenceRefID: taskID,
	})
	if err != nil {
		return db.AgentTaskQueue{}, fmt.Errorf("enqueue native Scholar question: %w", err)
	}
	raw, err := json.Marshal(evidence)
	if err != nil {
		return db.AgentTaskQueue{}, err
	}
	return q.BindQueuedScholarQuestionEvidence(ctx, db.BindQueuedScholarQuestionEvidenceParams{ID: taskID, Evidence: raw})
}

func (s *WorkflowService) AttestScholarQuestion(
	ctx context.Context, workspaceID, taskID pgtype.UUID, tokenTaskID, tokenAgentID string,
	request ScholarQuestionAttestRequest,
) (ScholarQuestionAttestation, error) {
	var proof ScholarQuestionAttestation
	if util.UUIDToString(workspaceID) != publicationWorkspaceID ||
		tokenTaskID != util.UUIDToString(taskID) || tokenAgentID != scholarQuestionLead || !request.valid() {
		return proof, ErrScholarQuestionUnauthorized
	}
	if s.TxStarter == nil {
		return proof, errors.New("Scholar question requires a workflow transaction")
	}
	err := s.runInTx(ctx, func(q *db.Queries) error {
		if err := q.AcquireWorkflowClaimLock(ctx); err != nil {
			return err
		}
		task, err := q.LockScholarQuestionTask(ctx, taskID)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrScholarQuestionUnauthorized
		}
		if err != nil {
			return err
		}
		evidence, err := scholarQuestionTaskBinding(task)
		if err != nil || task.Status != "running" || util.UUIDToString(task.AgentID) != tokenAgentID {
			return ErrScholarQuestionUnauthorized
		}
		if err := lockScholarQuestionTarget(ctx, q, evidence.Target); err != nil {
			return err
		}
		now := time.Now()
		proof = ScholarQuestionAttestation{
			scholarQuestionTaskEvidence: evidence, ScholarQuestionAttestRequest: request,
			TaskID: tokenTaskID, IssuedAt: now.Unix(), ExpiresAt: now.Add(scholarQuestionAttestationTTL).Unix(),
		}
		proof.EngineSignature, err = scholarQuestionSign(scholarQuestionAttestationDomain, proof)
		return err
	})
	return proof, err
}

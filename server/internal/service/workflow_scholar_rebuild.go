package service

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

const (
	scholarRebuildAudience = "multica.publication.workflow-gate.rebuild"
	scholarRebuildRequest  = "scholar_graph_gate_rebuild_request_v1"
	scholarRebuildProof    = "scholar_graph_gate_rebuild_v1"
	scholarRebuildDomain   = "multica.publication.workflow-gate.rebuild.v1\n"
	scholarRebuildEvent    = "workflow.scholar_rebuild"
)

var (
	ErrScholarRebuildConflict = errors.New("Scholar rebuild is no longer current or lacks verified evidence")
	sha256Hex                 = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

type scholarRebuildBinding struct {
	SchemaVersion             int                           `json:"schema_version"`
	OperationID               string                        `json:"operation_id"`
	OperatorProfileID         string                        `json:"operator_profile_id"`
	Mode                      string                        `json:"mode"`
	PreviousProposalID        string                        `json:"previous_proposal_id"`
	PreviousDecisionID        *string                       `json:"previous_decision_id"`
	PreviousApplicationID     string                        `json:"previous_application_id"`
	PreviousGateReceiptDigest *string                       `json:"previous_gate_receipt_digest"`
	PreviousQuestion          *scholarQuestionRebuildOrigin `json:"previous_question"`
	PreviousTarget            scholarGateTarget             `json:"previous_target"`
}

type scholarQuestionRebuildOrigin struct {
	QuestionID            string `json:"question_id"`
	ApplicationID         string `json:"application_id"`
	ObsoleteReceiptDigest string `json:"obsolete_receipt_digest"`
}

type scholarRebuildIntent struct {
	scholarRebuildBinding
	Audience                string                  `json:"audience"`
	Operation               string                  `json:"operation"`
	ItemID                  string                  `json:"item_id"`
	Reason                  string                  `json:"reason"`
	PreviousProposalVersion int                     `json:"previous_proposal_version"`
	PreviousProposalDigest  string                  `json:"previous_proposal_digest"`
	ObsoleteQuestionReceipt *ScholarQuestionReceipt `json:"obsolete_question_receipt"`
}

type ScholarRebuildProof struct {
	scholarRebuildBinding
	Operation                       string            `json:"operation"`
	AuthorizationDigest             string            `json:"authorization_digest"`
	ReplacementTarget               scholarGateTarget `json:"replacement_target"`
	ReplacementPredecessorNodeID    string            `json:"replacement_predecessor_node_id"`
	ReplacementPredecessorAttemptID string            `json:"replacement_predecessor_attempt_id"`
	CheckpointProvenanceDigest      *string           `json:"checkpoint_provenance_digest"`
	EngineSignature                 string            `json:"engine_signature,omitempty"`
}

type ScholarRebuildStatus struct {
	OperationID       string               `json:"operation_id"`
	RunID             string               `json:"run_id"`
	NodeID            string               `json:"node_id"`
	State             string               `json:"state"`
	PredecessorNodeID string               `json:"predecessor_node_id,omitempty"`
	Reason            string               `json:"reason,omitempty"`
	Proof             *ScholarRebuildProof `json:"proof,omitempty"`
}

type scholarRebuildRecord struct {
	scholarRebuildBinding
	AuthorizationDigest        string                    `json:"authorization_digest"`
	ReplacementRunID           string                    `json:"replacement_run_id"`
	ReplacementNodeID          string                    `json:"replacement_node_id"`
	ReplacementGeneration      int32                     `json:"replacement_generation"`
	ReplacementEpoch           int64                     `json:"replacement_epoch"`
	RequestedAt                int64                     `json:"requested_at"`
	Predecessor                db.WorkflowNodeResult     `json:"previous_predecessor_result"`
	CheckpointProvenanceDigest *string                   `json:"checkpoint_provenance_digest"`
	CheckpointOrigins          []scholarCheckpointOrigin `json:"checkpoint_origins,omitempty"`
}

func verifyScholarRebuildIntent(envelope ScholarGateEnvelope) (scholarRebuildIntent, string, error) {
	var intent scholarRebuildIntent
	key, keyErr := base64.RawURLEncoding.Strict().DecodeString(os.Getenv("MULTICA_SCHOLAR_GATE_PUBLIC_KEY"))
	if keyErr != nil || len(key) != ed25519.PublicKeySize ||
		len(envelope.Payload) > base64.RawURLEncoding.EncodedLen(maxScholarGatePayload) ||
		len(envelope.Signature) != base64.RawURLEncoding.EncodedLen(ed25519.SignatureSize) {
		return intent, "", ErrScholarGateUnauthorized
	}
	raw, rawErr := base64.RawURLEncoding.Strict().DecodeString(envelope.Payload)
	sig, sigErr := base64.RawURLEncoding.Strict().DecodeString(envelope.Signature)
	if rawErr != nil || sigErr != nil || !ed25519.Verify(key, raw, sig) ||
		strictScholarGateJSON(raw, &intent) != nil {
		return intent, "", ErrScholarGateUnauthorized
	}
	target := intent.PreviousTarget
	for _, id := range []string{intent.OperationID, intent.OperatorProfileID, intent.ItemID,
		intent.PreviousProposalID, intent.PreviousApplicationID,
		target.IssueID, target.RunID, target.NodeID} {
		if !canonicalScholarGateID(id) {
			return intent, "", ErrScholarGateUnauthorized
		}
	}
	if intent.SchemaVersion != 1 || intent.Audience != scholarRebuildAudience || intent.Operation != scholarRebuildRequest ||
		(intent.Mode != "held_in_place" && intent.Mode != "aborted_replacement") ||
		intent.PreviousProposalVersion < 1 || !sha256Hex.MatchString(intent.PreviousProposalDigest) ||
		utf8.RuneCountInString(strings.TrimSpace(intent.Reason)) < 8 || utf8.RuneCountInString(intent.Reason) > 2000 ||
		target.WorkspaceID != publicationWorkspaceID || target.ProjectID != publicationProjectID ||
		target.Generation < 1 || target.ClaimEpoch == nil || *target.ClaimEpoch < 0 ||
		!scholarGateSlug.MatchString(target.BookSlug) || !scholarGateSlug.MatchString(target.PassageKey) ||
		!scholarGateCommit.MatchString(target.PredecessorCommit) || !scholarGateDigest.MatchString(target.PredecessorArtifactDigest) ||
		target.ReviewedPath == "" || target.ReviewedPath != scholarGateReviewedPath(target.PassageKey, target.Stage) {
		return intent, "", ErrScholarGateUnauthorized
	}
	if origin := intent.PreviousQuestion; origin != nil {
		if intent.Mode != "aborted_replacement" || intent.PreviousDecisionID != nil || intent.PreviousGateReceiptDigest != nil ||
			intent.ObsoleteQuestionReceipt == nil || !canonicalScholarGateID(origin.QuestionID) ||
			origin.ApplicationID != intent.PreviousApplicationID || !scholarGateDigest.MatchString(origin.ObsoleteReceiptDigest) {
			return intent, "", ErrScholarGateUnauthorized
		}
	} else if intent.ObsoleteQuestionReceipt != nil || intent.PreviousDecisionID == nil ||
		!canonicalScholarGateID(*intent.PreviousDecisionID) || intent.PreviousGateReceiptDigest == nil ||
		!scholarGateDigest.MatchString(*intent.PreviousGateReceiptDigest) {
		return intent, "", ErrScholarGateUnauthorized
	}
	return intent, fmt.Sprintf("sha256:%x", sha256.Sum256(raw)), nil
}

func rebuildEngineSigner() (ed25519.PrivateKey, error) {
	seed, err := base64.RawURLEncoding.Strict().DecodeString(os.Getenv("MULTICA_SCHOLAR_GATE_RECEIPT_SIGNING_KEY"))
	if err != nil || len(seed) != ed25519.SeedSize {
		return nil, ErrScholarGateNoSigner
	}
	return ed25519.NewKeyFromSeed(seed), nil
}

func verifiedStoredRebuildGate(raw []byte, signer ed25519.PrivateKey) (scholarGateManifest, error) {
	var manifest scholarGateManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return manifest, ErrScholarRebuildConflict
	}
	digest, err := scholarGateReceiptDigest(manifest)
	if err != nil || digest != manifest.ReceiptDigest {
		return manifest, ErrScholarRebuildConflict
	}
	message, err := scholarGateReceiptMessage(manifest.ScholarGateReceipt)
	sig, sigErr := base64.RawURLEncoding.Strict().DecodeString(manifest.EngineSignature)
	if err != nil || sigErr != nil || !ed25519.Verify(signer.Public().(ed25519.PublicKey), message, sig) {
		return manifest, ErrScholarRebuildConflict
	}
	return manifest, nil
}

func verifyObsoleteRebuildQuestion(intent scholarRebuildIntent, signer ed25519.PrivateKey) error {
	receipt := intent.ObsoleteQuestionReceipt
	origin := intent.PreviousQuestion
	if receipt == nil || origin == nil || receipt.Disposition != "obsolete" ||
		!receipt.scholarQuestionBinding.valid() || receipt.QuestionID != origin.QuestionID ||
		receipt.ApplicationID != origin.ApplicationID || receipt.ProposalID != intent.PreviousProposalID ||
		receipt.ProposalVersion != intent.PreviousProposalVersion || receipt.ProposalDigest != intent.PreviousProposalDigest ||
		!reflect.DeepEqual(receipt.Target, intent.PreviousTarget) ||
		!scholarGateDigest.MatchString(receipt.AuthorizationDigest) {
		return ErrScholarRebuildConflict
	}
	signature, err := signScholarQuestionWire(signer.Seed(), scholarQuestionReceiptDomain, receipt)
	if err != nil || signature != receipt.EngineSignature {
		return ErrScholarRebuildConflict
	}
	digest, err := scholarRebuildQuestionReceiptDigest(receipt)
	if err != nil || digest != origin.ObsoleteReceiptDigest {
		return ErrScholarRebuildConflict
	}
	return nil
}

func scholarRebuildQuestionReceiptDigest(receipt *ScholarQuestionReceipt) (string, error) {
	raw, err := json.Marshal(receipt)
	if err != nil {
		return "", err
	}
	var fields map[string]any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&fields); err != nil {
		return "", err
	}
	canonical, err := json.Marshal(fields)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(canonical)), nil
}

func checkPriorScholarlyRecovery(ctx context.Context, q *db.Queries, run db.WorkflowRun, gate db.WorkflowNode,
	intent scholarRebuildIntent, signer ed25519.PrivateKey) (db.WorkflowNodeResult, error) {
	target := intent.PreviousTarget
	var empty db.WorkflowNodeResult
	if err := validateScholarGateBinding(run, gate, scholarGateAuthorization{Target: target}); err != nil {
		return empty, ErrScholarRebuildConflict
	}
	wantDisposition, wantRun := "held", "running"
	if intent.Mode == "aborted_replacement" {
		wantDisposition, wantRun = "aborted", "cancelled"
	}
	if run.Status != wantRun || gate.State != "cancelled" {
		return empty, ErrScholarRebuildConflict
	}
	if intent.PreviousQuestion != nil {
		if err := verifyObsoleteRebuildQuestion(intent, signer); err != nil {
			return empty, err
		}
	} else {
		attempt, err := q.GetScholarGateHistoricalAttempt(ctx, db.GetScholarGateHistoricalAttemptParams{
			NodeID: gate.ID, ClaimEpoch: *target.ClaimEpoch + 1,
		})
		if err != nil {
			return empty, fmt.Errorf("load previous Scholar gate attempt: %w", err)
		}
		receipt, err := verifiedStoredRebuildGate(attempt.Manifest, signer)
		if err != nil || receipt.ReceiptDigest != *intent.PreviousGateReceiptDigest ||
			receipt.Disposition != wantDisposition || receipt.ProposalID != intent.PreviousProposalID ||
			receipt.DecisionID != *intent.PreviousDecisionID || receipt.ApplicationID != intent.PreviousApplicationID ||
			receipt.RunID != target.RunID || receipt.NodeID != target.NodeID || receipt.Generation != target.Generation ||
			receipt.ClaimEpoch != *target.ClaimEpoch || receipt.AttemptID != util.UUIDToString(attempt.ID) ||
			receipt.PredecessorCommit != target.PredecessorCommit ||
			receipt.PredecessorArtifactDigest != target.PredecessorArtifactDigest {
			return empty, ErrScholarRebuildConflict
		}
	}
	if _, err := q.GetWorkflowNodeResult(ctx, gate.ID); !errors.Is(err, pgx.ErrNoRows) {
		if err != nil {
			return empty, err
		}
		return empty, ErrScholarRebuildConflict
	}
	predecessor, err := q.GetScholarRebuildIntegratedPredecessor(ctx, gate.ID)
	if err != nil || predecessor.CanonicalCommit != target.PredecessorCommit ||
		scholarWireArtifactDigest(predecessor.ArtifactDigest) != target.PredecessorArtifactDigest {
		return empty, ErrScholarRebuildConflict
	}
	return predecessor, nil
}

func (s *WorkflowService) RequestScholarRebuild(ctx context.Context, workspaceID, runID, nodeID pgtype.UUID,
	actorID string, envelope ScholarGateEnvelope) (ScholarRebuildStatus, error) {
	var status ScholarRebuildStatus
	member := os.Getenv("MULTICA_SCHOLAR_GATE_BRIDGE_MEMBER_ID")
	if !canonicalScholarGateID(member) || member != actorID {
		return status, ErrScholarGateUnauthorized
	}
	intent, digest, err := verifyScholarRebuildIntent(envelope)
	if err != nil {
		return status, err
	}
	target := intent.PreviousTarget
	if target.WorkspaceID != util.UUIDToString(workspaceID) || target.RunID != util.UUIDToString(runID) ||
		target.NodeID != util.UUIDToString(nodeID) {
		return status, ErrScholarGateUnauthorized
	}
	signer, err := rebuildEngineSigner()
	if err != nil {
		return status, err
	}
	err = s.runInTx(ctx, func(q *db.Queries) error {
		if err := q.AcquireWorkflowClaimLock(ctx); err != nil {
			return err
		}
		run, err := q.GetWorkflowRunInWorkspace(ctx, db.GetWorkflowRunInWorkspaceParams{ID: runID, WorkspaceID: workspaceID})
		if err != nil {
			return err
		}
		record, err := loadScholarRebuildRecord(ctx, q, runID, nodeID, intent.OperationID)
		if err == nil {
			if record.AuthorizationDigest != digest {
				return ErrScholarRebuildConflict
			}
			status, err = readScholarRebuildStatus(ctx, q, workspaceID, record, signer)
			return err
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		gate, err := q.GetWorkflowNode(ctx, nodeID)
		if err != nil {
			return err
		}
		competing, err := q.ScholarRebuildHasCompetingWorkflow(ctx, db.ScholarRebuildHasCompetingWorkflowParams{
			IssueID: gate.IssueID, PreviousRunID: run.ID, WorkspaceID: run.WorkspaceID, ProjectID: run.ProjectID,
		})
		if err != nil {
			return err
		}
		if competing {
			return ErrScholarRebuildConflict
		}
		previous, err := checkPriorScholarlyRecovery(ctx, q, run, gate, intent, signer)
		if err != nil {
			return err
		}
		spec, nodes, err := scholarRebuildSpec(ctx, q, run, gate, util.MustParseUUID(actorID))
		if err != nil {
			return err
		}
		if err := checkScholarRecoveryDependents(ctx, q, spec, nodes, gate); err != nil {
			return err
		}
		record = scholarRebuildRecord{scholarRebuildBinding: intent.scholarRebuildBinding,
			AuthorizationDigest: digest, Predecessor: previous, RequestedAt: time.Now().Unix()}
		var replacement db.WorkflowNode
		if intent.Mode == "held_in_place" {
			replacement, err = rebuildHeldScholarGate(ctx, q, gate, previous)
		} else {
			var origins []scholarCheckpointOrigin
			replacement, origins, err = rebuildAbortedScholarGate(ctx, q, spec, nodes, gate, previous, signer)
			if err == nil {
				record.CheckpointOrigins = origins
				provenance, marshalErr := json.Marshal(origins)
				if marshalErr != nil {
					return marshalErr
				}
				value := fmt.Sprintf("sha256:%x", sha256.Sum256(provenance))
				record.CheckpointProvenanceDigest = &value
			}
		}
		if err != nil {
			return err
		}
		record.ReplacementRunID, record.ReplacementNodeID = util.UUIDToString(replacement.RunID), util.UUIDToString(replacement.ID)
		record.ReplacementGeneration, record.ReplacementEpoch = replacement.Generation, replacement.ClaimEpoch
		payload, err := json.Marshal(record)
		if err != nil {
			return err
		}
		if _, err := q.InsertWorkflowAuditEvent(ctx, db.InsertWorkflowAuditEventParams{
			RunID: runID, NodeID: nodeID, EventType: scholarRebuildEvent, Payload: payload,
		}); err != nil {
			return err
		}
		status, err = readScholarRebuildStatus(ctx, q, workspaceID, record, signer)
		return err
	})
	return status, err
}

func loadScholarRebuildRecord(ctx context.Context, q *db.Queries, runID, nodeID pgtype.UUID,
	operationID string) (scholarRebuildRecord, error) {
	var record scholarRebuildRecord
	event, err := q.GetScholarRebuildOperation(ctx, db.GetScholarRebuildOperationParams{
		RunID: runID, NodeID: nodeID, OperationID: operationID,
	})
	if err != nil {
		return record, err
	}
	if err := json.Unmarshal(event.Payload, &record); err != nil {
		return record, err
	}
	return record, nil
}

func (s *WorkflowService) ReadScholarRebuild(ctx context.Context, workspaceID, runID, nodeID pgtype.UUID,
	operationID string) (ScholarRebuildStatus, error) {
	var status ScholarRebuildStatus
	signer, err := rebuildEngineSigner()
	if err != nil {
		return status, err
	}
	err = s.runInTx(ctx, func(q *db.Queries) error {
		if err := q.AcquireWorkflowClaimLock(ctx); err != nil {
			return err
		}
		if _, err := q.GetWorkflowRunInWorkspace(ctx, db.GetWorkflowRunInWorkspaceParams{
			ID: runID, WorkspaceID: workspaceID,
		}); err != nil {
			return err
		}
		record, err := loadScholarRebuildRecord(ctx, q, runID, nodeID, operationID)
		if err != nil {
			return err
		}
		status, err = readScholarRebuildStatus(ctx, q, workspaceID, record, signer)
		return err
	})
	return status, err
}

func readScholarRebuildStatus(ctx context.Context, q *db.Queries, workspaceID pgtype.UUID,
	record scholarRebuildRecord, signer ed25519.PrivateKey) (ScholarRebuildStatus, error) {
	status := ScholarRebuildStatus{OperationID: record.OperationID, RunID: record.ReplacementRunID,
		NodeID: record.ReplacementNodeID, State: "preparing"}
	run, err := q.GetWorkflowRunInWorkspace(ctx, db.GetWorkflowRunInWorkspaceParams{
		ID: util.MustParseUUID(record.ReplacementRunID), WorkspaceID: workspaceID,
	})
	if err != nil {
		return status, err
	}
	node, err := q.GetWorkflowNode(ctx, util.MustParseUUID(record.ReplacementNodeID))
	if err != nil {
		return status, err
	}
	if node.Generation != record.ReplacementGeneration || node.ClaimEpoch != record.ReplacementEpoch ||
		(run.Status != "running" && run.Status != "paused") || (node.State != "pending" && node.State != "waiting_human") {
		status.State, status.Reason = "attention", "The replacement workflow target is no longer current."
		return status, nil
	}
	if node.State != "waiting_human" || run.Status != "running" {
		deps, err := q.ListWorkflowNodeDependencies(ctx, node.ID)
		if err != nil || len(deps) != 1 {
			return status, ErrScholarRebuildConflict
		}
		predecessor, err := q.GetWorkflowNode(ctx, deps[0].DependsOnNodeID)
		if err != nil {
			return status, err
		}
		status.PredecessorNodeID = util.UUIDToString(predecessor.ID)
		lastActivity := time.Unix(record.RequestedAt, 0)
		if predecessor.UpdatedAt.Valid && predecessor.UpdatedAt.Time.After(lastActivity) {
			lastActivity = predecessor.UpdatedAt.Time
		}
		switch {
		case run.Status == "paused":
			status.State, status.Reason = "attention", "The replacement workflow is paused."
		case predecessor.State == "failed" || predecessor.State == "blocked" || predecessor.State == "cancelled":
			status.State, status.Reason = "attention", "The replacement predecessor needs operator recovery."
		case record.RequestedAt > 0 && time.Since(lastActivity) >= 30*time.Minute:
			status.State, status.Reason = "attention", "The replacement evidence has not integrated yet."
		}
		return status, nil
	}
	predecessor, err := q.GetScholarRebuildIntegratedPredecessor(ctx, node.ID)
	if err != nil {
		return status, err
	}
	if sameUUID(predecessor.AttemptID, record.Predecessor.AttemptID) ||
		!scholarGateCommit.MatchString(predecessor.CanonicalCommit) ||
		scholarWireArtifactDigest(predecessor.ArtifactDigest) == "" {
		return status, ErrScholarRebuildConflict
	}
	target := record.PreviousTarget
	target.RunID, target.NodeID = record.ReplacementRunID, record.ReplacementNodeID
	target.Generation, target.ClaimEpoch = node.Generation, &node.ClaimEpoch
	target.PredecessorCommit = predecessor.CanonicalCommit
	target.PredecessorArtifactDigest = scholarWireArtifactDigest(predecessor.ArtifactDigest)
	if err := validateScholarGateBinding(run, node, scholarGateAuthorization{Target: target}); err != nil {
		return status, ErrScholarRebuildConflict
	}
	proof := ScholarRebuildProof{scholarRebuildBinding: record.scholarRebuildBinding, Operation: scholarRebuildProof,
		AuthorizationDigest: record.AuthorizationDigest, ReplacementTarget: target,
		ReplacementPredecessorNodeID:    util.UUIDToString(predecessor.NodeID),
		ReplacementPredecessorAttemptID: util.UUIDToString(predecessor.AttemptID),
		CheckpointProvenanceDigest:      record.CheckpointProvenanceDigest}
	proof.EngineSignature, err = signScholarQuestionWire(signer.Seed(), scholarRebuildDomain, proof)
	if err != nil {
		return status, err
	}
	status.State, status.Proof = "ready", &proof
	return status, nil
}

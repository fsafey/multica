package service

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/util"
	"github.com/multica-ai/multica/server/internal/workflowchecker"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

const checkerObservationEvent = "workflow.scholar_checker_observed"

var (
	ErrScholarCheckerUnavailable  = errors.New("independent Scholar checker evidence unavailable")
	ErrScholarCheckerUnauthorized = errors.New("Scholar checker authority denied")
	checkerProposalDigest         = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

type checkerProposal struct {
	SchemaVersion   int               `json:"schema_version"`
	ProposalID      string            `json:"proposal_id"`
	ProposalVersion int               `json:"proposal_version"`
	ProposalDigest  string            `json:"proposal_digest"`
	Target          scholarGateTarget `json:"target"`
}

type checkerBinding struct {
	checkerProposal
	Operation string `json:"operation"`
	IssuedAt  int64  `json:"issued_at"`
	ExpiresAt int64  `json:"expires_at"`
}

type checkerEvidence struct {
	workflowchecker.Observation
	IntegrationEventID      string `json:"integration_event_id"`
	IntegrationLeaseAttempt int32  `json:"integration_lease_attempt"`
	IntegrationRuntimeID    string `json:"integration_runtime_id"`
	PredecessorNodeID       string `json:"predecessor_node_id"`
	PredecessorAttemptID    string `json:"predecessor_attempt_id"`
	PredecessorGeneration   int32  `json:"predecessor_generation"`
	PredecessorClaimEpoch   int64  `json:"predecessor_claim_epoch"`
	CheckedAt               int64  `json:"checked_at"`
}

type checkerProof struct {
	checkerProposal
	checkerEvidence
	Operation string `json:"operation"`
}

type checkerObservationRecord struct {
	checkerEvidence
	CanonicalCommit     string                        `json:"canonical_commit"`
	ArtifactDigest      string                        `json:"artifact_digest"`
	IntegrationDaemonID string                        `json:"integration_daemon_id"`
	TrustBaseline       workflowchecker.TrustBaseline `json:"trust_baseline"`
}

type WorkflowCheckerCompletion struct {
	DaemonID string
	Report   workflowchecker.IntegrationReport
}

func TrustedScholarCheckerDaemon(daemonID string) bool {
	return daemonID != "" && daemonID == os.Getenv("MULTICA_SCHOLAR_CHECKER_DAEMON_ID")
}

func checkerBookScope(run db.WorkflowRun, node db.WorkflowNode) workflowchecker.Scope {
	var metadata struct {
		BookSlug string `json:"book_slug"`
	}
	_ = json.Unmarshal(run.Metadata, &metadata)
	return workflowchecker.Scope{
		BookSlug: metadata.BookSlug, PassageKey: node.PassageKey,
		Stage: workflowchecker.StageForPredecessor(node.NodeKey),
	}
}

func checkerIntegrationFence(
	ctx context.Context, q *db.Queries, eventID, nodeID pgtype.UUID, commit string, completion WorkflowCheckerCompletion,
) (db.LockWorkflowCheckerIntegrationRow, error) {
	row, err := q.LockWorkflowCheckerIntegration(ctx, eventID)
	if err != nil {
		return row, err
	}
	if !TrustedScholarCheckerDaemon(completion.DaemonID) ||
		!workflowchecker.VerifyReport(util.UUIDToString(eventID), commit, completion.Report) || !sameUUID(row.NodeID, nodeID) ||
		row.EventType != "workflow.artifact_submitted" || row.ClaimedDaemonID.String != completion.DaemonID ||
		!row.ClaimedRuntimeID.Valid || !row.ClaimedAt.Valid || row.AttemptCount < 1 || row.AttemptCount != completion.Report.LeaseAttempt {
		return row, ErrScholarCheckerUnauthorized
	}
	if row.Status == "completed" {
		return row, nil
	}
	live, err := q.WorkflowCheckerIntegrationLeaseLive(ctx, eventID)
	if err != nil {
		return row, err
	}
	if row.Status != "processing" || !live {
		return row, ErrScholarCheckerUnavailable
	}
	return row, nil
}

func storeCheckerObservation(
	ctx context.Context, q *db.Queries, run db.WorkflowRun, node db.WorkflowNode, result db.WorkflowNodeResult,
	lease db.LockWorkflowCheckerIntegrationRow, completion WorkflowCheckerCompletion,
) error {
	scope := checkerBookScope(run, node)
	if !isPublicationWorkflow(run.ProjectID) || util.UUIDToString(run.WorkspaceID) != publicationWorkspaceID ||
		run.GraphKey != publicationGraphKey || run.GraphVersion != publicationGraphV3 ||
		!completion.Report.Observation.Eligible(scope) {
		return ErrScholarCheckerUnauthorized
	}
	baseline, ok := workflowchecker.TrustedBaseline(scope.BookSlug, completion.Report.Observation.TrustStateSHA256)
	if !ok {
		return ErrScholarCheckerUnauthorized
	}
	record := checkerObservationRecord{
		checkerEvidence: checkerEvidence{
			Observation: completion.Report.Observation, IntegrationEventID: util.UUIDToString(lease.ID),
			IntegrationLeaseAttempt: lease.AttemptCount, IntegrationRuntimeID: util.UUIDToString(lease.ClaimedRuntimeID),
			PredecessorNodeID: util.UUIDToString(node.ID), PredecessorAttemptID: util.UUIDToString(result.AttemptID),
			PredecessorGeneration: result.Generation, PredecessorClaimEpoch: result.ClaimEpoch, CheckedAt: lease.ClaimedAt.Time.Unix(),
		},
		CanonicalCommit: result.CanonicalCommit, ArtifactDigest: scholarWireArtifactDigest(result.ArtifactDigest),
		IntegrationDaemonID: completion.DaemonID, TrustBaseline: baseline,
	}
	if !workflowchecker.Commit.MatchString(record.CanonicalCommit) || record.ArtifactDigest == "" {
		return ErrScholarCheckerUnavailable
	}
	payload, err := json.Marshal(record)
	if err != nil {
		return err
	}
	live, err := q.WorkflowCheckerIntegrationLeaseLive(ctx, lease.ID)
	if err != nil {
		return err
	}
	if !live {
		return ErrScholarCheckerUnavailable
	}
	_, err = q.InsertWorkflowAuditEvent(ctx, db.InsertWorkflowAuditEventParams{
		RunID: run.ID, NodeID: node.ID, EventType: checkerObservationEvent, Payload: payload,
	})
	return err
}

func loadCheckerObservation(
	ctx context.Context, q *db.Queries, gateID pgtype.UUID, target scholarGateTarget, requireEligible bool,
) (checkerObservationRecord, error) {
	var record checkerObservationRecord
	result, err := q.GetWorkflowHumanGateDependencyResult(ctx, gateID)
	if err != nil {
		return record, err
	}
	predecessor, err := q.GetWorkflowNode(ctx, result.NodeID)
	if err != nil {
		return record, err
	}
	scope := workflowchecker.Scope{BookSlug: target.BookSlug, PassageKey: target.PassageKey, Stage: target.Stage}
	if predecessor.State != "completed" || predecessor.PassageKey != target.PassageKey ||
		util.UUIDToString(predecessor.RunID) != target.RunID || util.UUIDToString(predecessor.IssueID) != target.IssueID ||
		workflowchecker.StageForPredecessor(predecessor.NodeKey) != target.Stage ||
		result.Generation != predecessor.Generation || result.ClaimEpoch != predecessor.ClaimEpoch ||
		result.CanonicalCommit != target.PredecessorCommit ||
		scholarWireArtifactDigest(result.ArtifactDigest) != target.PredecessorArtifactDigest {
		return record, ErrScholarCheckerUnavailable
	}
	raw, err := q.GetWorkflowCheckerObservation(ctx, db.GetWorkflowCheckerObservationParams{
		NodeID: result.NodeID, PredecessorAttemptID: util.UUIDToString(result.AttemptID),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return record, ErrScholarCheckerUnavailable
	}
	if err != nil {
		return record, err
	}
	if strictScholarGateJSON(raw, &record) != nil ||
		record.PredecessorNodeID != util.UUIDToString(result.NodeID) ||
		record.PredecessorAttemptID != util.UUIDToString(result.AttemptID) ||
		record.PredecessorGeneration != result.Generation || record.PredecessorClaimEpoch != result.ClaimEpoch ||
		record.CanonicalCommit != target.PredecessorCommit || record.ArtifactDigest != target.PredecessorArtifactDigest ||
		(requireEligible && !record.Observation.Eligible(scope)) {
		return record, ErrScholarCheckerUnavailable
	}
	if requireEligible {
		baseline, ok := workflowchecker.TrustedBaseline(scope.BookSlug, record.TrustStateSHA256)
		if !ok || baseline != record.TrustBaseline {
			return record, ErrScholarCheckerUnavailable
		}
	}
	return record, nil
}

func sameCheckerTarget(left, right scholarGateTarget) bool {
	return reflect.DeepEqual(left, right)
}

func validCheckerTarget(target scholarGateTarget) bool {
	return target.WorkspaceID == publicationWorkspaceID && target.ProjectID == publicationProjectID &&
		(target.Stage == "02" || target.Stage == "05") && target.ClaimEpoch != nil && *target.ClaimEpoch >= 0 &&
		target.Generation > 0 && canonicalScholarGateID(target.IssueID) && canonicalScholarGateID(target.RunID) &&
		canonicalScholarGateID(target.NodeID) && workflowchecker.Commit.MatchString(target.PredecessorCommit) &&
		workflowchecker.Digest.MatchString(target.PredecessorArtifactDigest) &&
		workflowchecker.Slug.MatchString(target.PassageKey) && workflowchecker.Slug.MatchString(target.BookSlug) &&
		target.ReviewedPath == scholarGateReviewedPath(target.PassageKey, target.Stage)
}

func verifyCheckerEnvelope(envelope ScholarGateEnvelope, domain string, key ed25519.PublicKey, body any) error {
	if len(key) != ed25519.PublicKeySize || len(envelope.Payload) > base64.RawURLEncoding.EncodedLen(maxScholarGatePayload) ||
		len(envelope.Signature) != base64.RawURLEncoding.EncodedLen(ed25519.SignatureSize) {
		return ErrScholarCheckerUnauthorized
	}
	raw, rawErr := base64.RawURLEncoding.Strict().DecodeString(envelope.Payload)
	signature, sigErr := base64.RawURLEncoding.Strict().DecodeString(envelope.Signature)
	if rawErr != nil || sigErr != nil || !ed25519.Verify(key, append([]byte(domain), raw...), signature) {
		return ErrScholarCheckerUnauthorized
	}
	return strictScholarGateJSON(raw, body)
}

func validCheckerProposal(p checkerProposal) bool {
	return p.SchemaVersion == 1 && canonicalScholarGateID(p.ProposalID) && p.ProposalVersion > 0 &&
		checkerProposalDigest.MatchString(p.ProposalDigest) && validCheckerTarget(p.Target)
}

func checkerSigner() (ed25519.PrivateKey, error) {
	seed, err := base64.RawURLEncoding.Strict().DecodeString(os.Getenv("MULTICA_SCHOLAR_GATE_RECEIPT_SIGNING_KEY"))
	if err != nil || len(seed) != ed25519.SeedSize {
		return nil, ErrScholarGateNoSigner
	}
	return ed25519.NewKeyFromSeed(seed), nil
}

func signCheckerProof(proof checkerProof, signer ed25519.PrivateKey) (ScholarGateEnvelope, error) {
	prepared, err := json.Marshal(proof)
	if err != nil {
		return ScholarGateEnvelope{}, err
	}
	var keys map[string]any
	decoder := json.NewDecoder(bytes.NewReader(prepared))
	decoder.UseNumber()
	if err := decoder.Decode(&keys); err != nil {
		return ScholarGateEnvelope{}, err
	}
	raw, err := json.Marshal(keys)
	if err != nil {
		return ScholarGateEnvelope{}, err
	}
	message := append([]byte(workflowchecker.ProofDomain), raw...)
	return ScholarGateEnvelope{
		Payload:   base64.RawURLEncoding.EncodeToString(raw),
		Signature: base64.RawURLEncoding.EncodeToString(ed25519.Sign(signer, message)),
	}, nil
}

func (s *WorkflowService) IssueScholarCheckerProof(
	ctx context.Context, workspaceID, runID, nodeID pgtype.UUID, memberID, taskID, agentID string,
	envelope ScholarGateEnvelope,
) (ScholarGateEnvelope, error) {
	var result ScholarGateEnvelope
	var binding checkerBinding
	key, _ := base64.RawURLEncoding.Strict().DecodeString(os.Getenv("MULTICA_SCHOLAR_GATE_PUBLIC_KEY"))
	now := time.Now().Unix()
	if verifyCheckerEnvelope(envelope, workflowchecker.BindingDomain, key, &binding) != nil ||
		!validCheckerProposal(binding.checkerProposal) || binding.Operation != "scholar_graph_checker_binding_v1" ||
		binding.IssuedAt > now+5 || binding.ExpiresAt <= now || binding.ExpiresAt-binding.IssuedAt != 120 ||
		binding.Target.WorkspaceID != util.UUIDToString(workspaceID) || binding.Target.RunID != util.UUIDToString(runID) ||
		binding.Target.NodeID != util.UUIDToString(nodeID) || s.TxStarter == nil {
		return result, ErrScholarCheckerUnauthorized
	}
	err := s.runInTx(ctx, func(q *db.Queries) error {
		if err := q.AcquireWorkflowClaimLock(ctx); err != nil {
			return err
		}
		if binding.ExpiresAt <= time.Now().Unix() {
			return ErrScholarCheckerUnauthorized
		}
		if taskID != "" {
			configured := os.Getenv("MULTICA_SCHOLAR_CHECKER_PRODUCER_AGENT_ID")
			if !canonicalScholarGateID(taskID) || !canonicalScholarGateID(configured) || configured != agentID {
				return ErrScholarCheckerUnauthorized
			}
			task, err := q.GetAgentTask(ctx, util.MustParseUUID(taskID))
			if err != nil || task.Status != "running" ||
				util.UUIDToString(task.AgentID) != configured || util.UUIDToString(task.IssueID) != binding.Target.IssueID ||
				IsScholarQuestionTask(task) {
				return ErrScholarCheckerUnauthorized
			}
		} else if configured := os.Getenv("MULTICA_SCHOLAR_CHECKER_PRODUCER_MEMBER_ID"); !canonicalScholarGateID(configured) || memberID != configured {
			return ErrScholarCheckerUnauthorized
		}
		run, err := q.GetWorkflowRunInWorkspace(ctx, db.GetWorkflowRunInWorkspaceParams{ID: runID, WorkspaceID: workspaceID})
		if err != nil {
			return err
		}
		node, err := q.GetWorkflowNode(ctx, nodeID)
		if err != nil {
			return err
		}
		if run.Status != "running" || node.State != "waiting_human" || node.ClaimEpoch != *binding.Target.ClaimEpoch ||
			validateScholarGateBinding(run, node, scholarGateAuthorization{Target: binding.Target}) != nil {
			return ErrScholarCheckerUnavailable
		}
		record, err := loadCheckerObservation(ctx, q, nodeID, binding.Target, true)
		if err != nil {
			return err
		}
		signer, err := checkerSigner()
		if err != nil {
			return err
		}
		result, err = signCheckerProof(checkerProof{
			checkerProposal: binding.checkerProposal, checkerEvidence: record.checkerEvidence,
			Operation: "scholar_graph_gate_checker_v1",
		}, signer)
		return err
	})
	return result, err
}

func verifyServiceCheckerProof(ctx context.Context, q *db.Queries, nodeID pgtype.UUID, auth scholarGateAuthorization) error {
	signer, err := checkerSigner()
	if err != nil {
		return err
	}
	var proof checkerProof
	if auth.CheckerProof == nil ||
		verifyCheckerEnvelope(*auth.CheckerProof, workflowchecker.ProofDomain, signer.Public().(ed25519.PublicKey), &proof) != nil ||
		!validCheckerProposal(proof.checkerProposal) || proof.Operation != "scholar_graph_gate_checker_v1" ||
		proof.ProposalID != auth.ProposalID || proof.ProposalVersion != auth.ProposalVersion ||
		proof.ProposalDigest != auth.ProposalDigest || !sameCheckerTarget(proof.Target, auth.Target) {
		return ErrScholarCheckerUnauthorized
	}
	// The immutable Scholar service seal marks the authority instant. Compare
	// retained facts here so later calibration changes cannot strand the seal.
	record, err := loadCheckerObservation(ctx, q, nodeID, auth.Target, false)
	if err != nil {
		return err
	}
	if record.checkerEvidence != proof.checkerEvidence {
		return fmt.Errorf("%w: retained checker observation differs", ErrScholarCheckerUnauthorized)
	}
	return nil
}

func checkCheckerIntegrationReplay(
	ctx context.Context, q *db.Queries, result db.WorkflowNodeResult, lease db.LockWorkflowCheckerIntegrationRow,
	completion WorkflowCheckerCompletion,
) error {
	raw, err := q.GetWorkflowCheckerObservation(ctx, db.GetWorkflowCheckerObservationParams{
		NodeID: result.NodeID, PredecessorAttemptID: util.UUIDToString(result.AttemptID),
	})
	if err != nil {
		return ErrScholarCheckerUnavailable
	}
	var record checkerObservationRecord
	if strictScholarGateJSON(raw, &record) != nil ||
		record.IntegrationEventID != util.UUIDToString(lease.ID) ||
		record.IntegrationLeaseAttempt != lease.AttemptCount ||
		record.IntegrationRuntimeID != util.UUIDToString(lease.ClaimedRuntimeID) ||
		record.Observation != completion.Report.Observation || record.IntegrationDaemonID != completion.DaemonID {
		return ErrScholarCheckerUnauthorized
	}
	return nil
}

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
	"io"
	"os"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

const (
	scholarGateOperation   = "scholar_decision_gate_v1"
	scholarGateAudience    = "multica.publication.workflow-gate"
	scholarReceiptDomain   = "multica.publication.workflow-gate.receipt.v1\n"
	publicationProjectID   = "06666d70-f023-48cc-80ad-c5ac35ececb2"
	publicationWorkspaceID = "b1de3750-4ff8-44fe-87cb-f1444b37a74f"
	publicationGraphKey    = "pub-passage-production"
	publicationGraphV3     = "3"
	maxScholarGatePayload  = 32768
)

var (
	ErrScholarGateUnauthorized = errors.New("Scholar gate authorization denied")
	ErrScholarGateNoSigner     = errors.New("Scholar gate receipt signer is unavailable")
	errScholarGateNoReceipt    = errors.New("Scholar gate has no durable disposition")
	scholarGateCommit          = regexp.MustCompile(`^[0-9a-f]{40}$`)
	scholarGateDigest          = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	scholarGateSlug            = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)
)

type scholarGateContract struct {
	Operation    string `json:"operation"`
	Gate         string `json:"gate"`
	ReviewedPath string `json:"reviewed_path"`
}

type ScholarGateEnvelope struct {
	Payload   string `json:"payload"`
	Signature string `json:"signature"`
}

type scholarGateTarget struct {
	WorkspaceID               string `json:"workspace_id"`
	ProjectID                 string `json:"project_id"`
	IssueID                   string `json:"issue_id"`
	RunID                     string `json:"run_id"`
	NodeID                    string `json:"node_id"`
	Generation                int32  `json:"generation"`
	ClaimEpoch                *int64 `json:"claim_epoch"`
	BookSlug                  string `json:"book_slug"`
	PassageKey                string `json:"passage_key"`
	Stage                     string `json:"stage"`
	PredecessorCommit         string `json:"predecessor_commit"`
	PredecessorArtifactDigest string `json:"predecessor_artifact_digest"`
	ReviewedPath              string `json:"reviewed_path"`
}

type scholarGateAuthorization struct {
	SchemaVersion   int                  `json:"schema_version"`
	Audience        string               `json:"audience"`
	Operation       string               `json:"operation"`
	ApplicationID   string               `json:"application_id"`
	DecisionID      string               `json:"decision_id"`
	ProposalID      string               `json:"proposal_id"`
	ProposalVersion int                  `json:"proposal_version"`
	Verdict         string               `json:"verdict"`
	ActorKind       string               `json:"actor_kind"`
	Reason          *string              `json:"reason,omitempty"`
	Target          scholarGateTarget    `json:"target"`
	ProposalDigest  string               `json:"proposal_digest,omitempty"`
	CheckerProof    *ScholarGateEnvelope `json:"checker_proof,omitempty"`
	// Computed from the exact verified envelope bytes.
	digest string
}

type ScholarGateReceipt struct {
	SchemaVersion             int    `json:"schema_version"`
	Operation                 string `json:"operation"`
	ApplicationID             string `json:"application_id"`
	DecisionID                string `json:"decision_id"`
	ProposalID                string `json:"proposal_id"`
	RunID                     string `json:"run_id"`
	NodeID                    string `json:"node_id"`
	Generation                int32  `json:"generation"`
	ClaimEpoch                int64  `json:"claim_epoch"`
	PredecessorCommit         string `json:"predecessor_commit"`
	PredecessorArtifactDigest string `json:"predecessor_artifact_digest"`
	AttemptID                 string `json:"attempt_id"`
	Verdict                   string `json:"verdict"`
	Disposition               string `json:"disposition"`
	ReceiptDigest             string `json:"receipt_digest,omitempty"`
	EngineSignature           string `json:"engine_signature,omitempty"`
}

type scholarGateManifest struct {
	ScholarGateReceipt
	AuthorizationDigest string  `json:"authorization_digest"`
	Reason              *string `json:"reason,omitempty"`
}

func isPublicationWorkflow(projectID pgtype.UUID) bool {
	return util.UUIDToString(projectID) == publicationProjectID
}

func scholarGateReviewedPath(passageKey, stage string) string {
	var file string
	switch stage {
	case "02":
		file = "02-glossary.md"
	case "05":
		file = "05-bilingual-revision.md"
	case "10":
		file = "09-publication-edit.md"
	default:
		return ""
	}
	return "pipeline-output/" + passageKey + "/" + file
}

// Native bundle results use bare SHA-256 hex. The Scholar wire uses an
// algorithm prefix; normalize only at the binding boundary.
func scholarWireArtifactDigest(digest string) string {
	if scholarGateDigest.MatchString(digest) {
		return digest
	}
	if prefixed := "sha256:" + digest; scholarGateDigest.MatchString(prefixed) {
		return prefixed
	}
	return ""
}

func canonicalScholarGateID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && id.String() == value
}

func strictScholarGateJSON(raw []byte, destination any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
		return err
	}
	if err := decoder.Decode(new(json.RawMessage)); !errors.Is(err, io.EOF) {
		return errors.New("unexpected content after Scholar gate JSON")
	}
	return nil
}

func verifyScholarGateEnvelope(envelope ScholarGateEnvelope, publicKey ed25519.PublicKey) (scholarGateAuthorization, error) {
	if len(publicKey) != ed25519.PublicKeySize ||
		len(envelope.Payload) > base64.RawURLEncoding.EncodedLen(maxScholarGatePayload) ||
		len(envelope.Signature) != base64.RawURLEncoding.EncodedLen(ed25519.SignatureSize) {
		return scholarGateAuthorization{}, ErrScholarGateUnauthorized
	}
	raw, rawErr := base64.RawURLEncoding.Strict().DecodeString(envelope.Payload)
	signature, sigErr := base64.RawURLEncoding.Strict().DecodeString(envelope.Signature)
	if rawErr != nil || sigErr != nil || !ed25519.Verify(publicKey, raw, signature) {
		return scholarGateAuthorization{}, ErrScholarGateUnauthorized
	}
	var auth scholarGateAuthorization
	if err := strictScholarGateJSON(raw, &auth); err != nil {
		return auth, ErrScholarGateUnauthorized
	}
	target := auth.Target
	for _, id := range []string{
		auth.ApplicationID, auth.DecisionID, auth.ProposalID,
		target.WorkspaceID, target.ProjectID, target.IssueID, target.RunID, target.NodeID,
	} {
		if !canonicalScholarGateID(id) {
			return auth, ErrScholarGateUnauthorized
		}
	}
	if auth.SchemaVersion != 1 || auth.Operation != scholarGateOperation || auth.Audience != scholarGateAudience ||
		auth.ProposalVersion < 1 || target.Generation < 1 || target.ClaimEpoch == nil || *target.ClaimEpoch < 0 ||
		!scholarGateSlug.MatchString(target.BookSlug) || !scholarGateSlug.MatchString(target.PassageKey) ||
		!scholarGateCommit.MatchString(target.PredecessorCommit) ||
		!scholarGateDigest.MatchString(target.PredecessorArtifactDigest) ||
		target.ReviewedPath == "" || target.ReviewedPath != scholarGateReviewedPath(target.PassageKey, target.Stage) {
		return auth, ErrScholarGateUnauthorized
	}
	if auth.Reason != nil && utf8.RuneCountInString(*auth.Reason) > 2000 {
		return auth, ErrScholarGateUnauthorized
	}
	if auth.Verdict != "approved" && (auth.Reason == nil || utf8.RuneCountInString(strings.TrimSpace(*auth.Reason)) < 8) {
		return auth, ErrScholarGateUnauthorized
	}
	switch auth.ActorKind {
	case "human":
		if auth.CheckerProof != nil || auth.ProposalDigest != "" {
			return auth, ErrScholarGateUnauthorized
		}
	case "service":
		if auth.Verdict != "approved" || !validCheckerTarget(target) || auth.CheckerProof == nil ||
			!checkerProposalDigest.MatchString(auth.ProposalDigest) {
			return auth, ErrScholarGateUnauthorized
		}
	default:
		return auth, ErrScholarGateUnauthorized
	}
	switch auth.Verdict {
	case "approved", "rejected", "changes_requested":
	default:
		return auth, ErrScholarGateUnauthorized
	}
	auth.digest = fmt.Sprintf("sha256:%x", sha256.Sum256(raw))
	return auth, nil
}

func validateScholarGateBinding(run db.WorkflowRun, node db.WorkflowNode, auth scholarGateAuthorization) error {
	target := auth.Target
	var book struct {
		Slug string `json:"book_slug"`
	}
	if err := json.Unmarshal(run.Metadata, &book); err != nil {
		return fmt.Errorf("read Publication book identity: %w", err)
	}
	var contract scholarGateContract
	if err := strictPublicationContractJSON(node.OutputContract, &contract, "operation", "gate", "reviewed_path"); err != nil {
		return fmt.Errorf("read Scholar gate contract: %w", err)
	}
	if run.GraphKey != publicationGraphKey || run.GraphVersion != publicationGraphV3 ||
		util.UUIDToString(run.WorkspaceID) != target.WorkspaceID ||
		util.UUIDToString(run.ProjectID) != target.ProjectID ||
		util.UUIDToString(run.ID) != target.RunID || !sameUUID(run.ID, node.RunID) ||
		util.UUIDToString(node.ID) != target.NodeID || util.UUIDToString(node.IssueID) != target.IssueID ||
		node.PassageKey != target.PassageKey || book.Slug != target.BookSlug ||
		node.ExecutorKind != "human_gate" || node.NodeKey != "gate-"+target.Stage ||
		contract.Operation != scholarGateOperation || contract.Gate != node.NodeKey ||
		contract.ReviewedPath != target.ReviewedPath || node.Generation != target.Generation {
		return errors.New("Scholar gate authorization does not match this graph node")
	}
	return nil
}

func (s *WorkflowService) CompleteScholarGate(
	ctx context.Context, workspaceID, runID, nodeID pgtype.UUID, actorID string, envelope ScholarGateEnvelope,
) (ScholarGateReceipt, error) {
	bridgeMember := os.Getenv("MULTICA_SCHOLAR_GATE_BRIDGE_MEMBER_ID")
	if !canonicalScholarGateID(bridgeMember) || bridgeMember != actorID {
		return ScholarGateReceipt{}, ErrScholarGateUnauthorized
	}
	key, err := base64.RawURLEncoding.Strict().DecodeString(os.Getenv("MULTICA_SCHOLAR_GATE_PUBLIC_KEY"))
	if err != nil {
		return ScholarGateReceipt{}, ErrScholarGateUnauthorized
	}
	auth, err := verifyScholarGateEnvelope(envelope, ed25519.PublicKey(key))
	if err != nil {
		return ScholarGateReceipt{}, err
	}
	if auth.Target.WorkspaceID != publicationWorkspaceID || auth.Target.ProjectID != publicationProjectID ||
		auth.Target.WorkspaceID != util.UUIDToString(workspaceID) ||
		auth.Target.RunID != util.UUIDToString(runID) || auth.Target.NodeID != util.UUIDToString(nodeID) {
		return ScholarGateReceipt{}, ErrScholarGateUnauthorized
	}

	if s.TxStarter == nil {
		return ScholarGateReceipt{}, errors.New("Scholar gate requires a workflow transaction")
	}

	var receipt ScholarGateReceipt
	err = s.runInTx(ctx, func(qtx *db.Queries) error {
		if err := qtx.AcquireWorkflowClaimLock(ctx); err != nil {
			return fmt.Errorf("lock workflow gate: %w", err)
		}
		run, err := qtx.GetWorkflowRunInWorkspace(ctx, db.GetWorkflowRunInWorkspaceParams{
			ID: runID, WorkspaceID: workspaceID,
		})
		if err != nil {
			return fmt.Errorf("load Scholar workflow run: %w", err)
		}
		node, err := qtx.GetWorkflowNode(ctx, nodeID)
		if err != nil {
			return fmt.Errorf("load Scholar workflow gate: %w", err)
		}
		if node.Generation > auth.Target.Generation {
			// Rebuild keeps the node identity and fences all earlier attempts.
			// An earlier authorization can only read its retained receipt.
			historical := node
			historical.Generation = auth.Target.Generation
			if err := validateScholarGateBinding(run, historical, auth); err != nil {
				return err
			}
			attempt, err := qtx.GetScholarGateHistoricalAttempt(ctx, db.GetScholarGateHistoricalAttemptParams{
				NodeID: node.ID, ClaimEpoch: *auth.Target.ClaimEpoch + 1,
			})
			if errors.Is(err, pgx.ErrNoRows) {
				return errScholarGateNoReceipt
			}
			if err != nil {
				return err
			}
			receipt, err = verifyRetainedScholarGateReceipt(attempt.Manifest, attempt.ArtifactDigest.String, auth)
			return err
		}
		if err := validateScholarGateBinding(run, node, auth); err != nil {
			return err
		}
		if node.State == "completed" || node.State == "cancelled" {
			receipt, err = readScholarGateReceipt(ctx, qtx, node, auth)
			if !errors.Is(err, errScholarGateNoReceipt) {
				return err
			}
		}
		disposition, err := scholarGateDisposition(run, node, auth)
		if err != nil {
			return err
		}
		dependency, err := qtx.GetWorkflowHumanGateDependencyResult(ctx, nodeID)
		if err != nil {
			return fmt.Errorf("load Scholar gate predecessor: %w", err)
		}
		if dependency.CanonicalCommit != auth.Target.PredecessorCommit ||
			scholarWireArtifactDigest(dependency.ArtifactDigest) != auth.Target.PredecessorArtifactDigest {
			return errors.New("Scholar gate authorization does not match integrated predecessor evidence")
		}
		if auth.ActorKind == "service" {
			if err := verifyServiceCheckerProof(ctx, qtx, nodeID, auth); err != nil {
				return err
			}
		}
		receipt, err = recordScholarGate(ctx, qtx, node, auth, disposition)
		return err
	})
	return receipt, err
}

func scholarGateDisposition(run db.WorkflowRun, node db.WorkflowNode, auth scholarGateAuthorization) (string, error) {
	if node.ClaimEpoch == *auth.Target.ClaimEpoch {
		if run.Status == "cancelled" && node.State == "cancelled" {
			return "aborted", nil
		}
		if run.Status == "running" && node.State == "waiting_human" {
			if auth.Verdict == "approved" {
				return "released", nil
			}
			return "held", nil
		}
	}
	return "", errors.New("Scholar gate target is no longer waiting at the authorized epoch")
}

func canonicalScholarGateJSON(value any) ([]byte, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	// A map produces sorted keys while RawMessage preserves integer spellings.
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	return json.Marshal(fields)
}

func scholarGateReceiptDigest(manifest scholarGateManifest) (string, error) {
	manifest.Reason = nil
	manifest.ReceiptDigest = ""
	manifest.EngineSignature = ""
	canonical, err := canonicalScholarGateJSON(manifest)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(canonical)), nil
}

func scholarGateReceiptMessage(receipt ScholarGateReceipt) ([]byte, error) {
	receipt.EngineSignature = ""
	canonical, err := canonicalScholarGateJSON(receipt)
	if err != nil {
		return nil, err
	}
	return append([]byte(scholarReceiptDomain), canonical...), nil
}

func signScholarGateReceipt(record *scholarGateManifest, signer ed25519.PrivateKey) error {
	digest, err := scholarGateReceiptDigest(*record)
	if err != nil {
		return err
	}
	record.ReceiptDigest = digest
	message, err := scholarGateReceiptMessage(record.ScholarGateReceipt)
	if err != nil {
		return err
	}
	record.EngineSignature = base64.RawURLEncoding.EncodeToString(ed25519.Sign(signer, message))
	return nil
}

func readScholarGateReceipt(ctx context.Context, qtx *db.Queries, node db.WorkflowNode, auth scholarGateAuthorization) (ScholarGateReceipt, error) {
	var raw []byte
	var digest string
	if node.State == "completed" {
		result, err := qtx.GetWorkflowNodeResult(ctx, node.ID)
		if err != nil {
			return ScholarGateReceipt{}, fmt.Errorf("read applied Scholar gate: %w", err)
		}
		raw, digest = result.Manifest, result.ArtifactDigest
	} else {
		attempts, err := qtx.ListWorkflowNodeAttempts(ctx, node.ID)
		if err != nil {
			return ScholarGateReceipt{}, fmt.Errorf("read held Scholar gate: %w", err)
		}
		for _, attempt := range attempts {
			if attempt.ClaimEpoch == *auth.Target.ClaimEpoch+1 && attempt.DaemonID == "human-gate" {
				raw, digest = attempt.Manifest, attempt.ArtifactDigest.String
				break
			}
		}
	}
	if len(raw) == 0 {
		return ScholarGateReceipt{}, errScholarGateNoReceipt
	}
	return verifyRetainedScholarGateReceipt(raw, digest, auth)
}

func verifyRetainedScholarGateReceipt(raw []byte, digest string, auth scholarGateAuthorization) (ScholarGateReceipt, error) {
	var prior scholarGateManifest
	if err := json.Unmarshal(raw, &prior); err != nil || prior.AuthorizationDigest != auth.digest ||
		prior.ApplicationID != auth.ApplicationID || !scholarGateDigest.MatchString(digest) {
		return ScholarGateReceipt{}, errors.New("Scholar gate already has a different disposition or was cancelled")
	}
	expected, err := scholarGateReceiptDigest(prior)
	if err != nil || digest != expected || prior.ReceiptDigest != digest ||
		len(prior.EngineSignature) != base64.RawURLEncoding.EncodedLen(ed25519.SignatureSize) {
		return ScholarGateReceipt{}, errors.New("stored Scholar gate signed receipt is invalid")
	}
	return prior.ScholarGateReceipt, nil
}

func recordScholarGate(ctx context.Context, qtx *db.Queries, node db.WorkflowNode, auth scholarGateAuthorization, disposition string) (ScholarGateReceipt, error) {
	seed, err := base64.RawURLEncoding.Strict().DecodeString(os.Getenv("MULTICA_SCHOLAR_GATE_RECEIPT_SIGNING_KEY"))
	if err != nil || len(seed) != ed25519.SeedSize {
		return ScholarGateReceipt{}, ErrScholarGateNoSigner
	}
	attemptID := newWorkflowUUID()
	receipt := ScholarGateReceipt{
		SchemaVersion: 1, Operation: scholarGateOperation,
		ApplicationID: auth.ApplicationID, DecisionID: auth.DecisionID, ProposalID: auth.ProposalID,
		RunID: auth.Target.RunID, NodeID: auth.Target.NodeID, Generation: node.Generation, ClaimEpoch: node.ClaimEpoch,
		PredecessorCommit: auth.Target.PredecessorCommit, PredecessorArtifactDigest: auth.Target.PredecessorArtifactDigest,
		AttemptID: util.UUIDToString(attemptID), Verdict: auth.Verdict, Disposition: disposition,
	}
	record := scholarGateManifest{ScholarGateReceipt: receipt, AuthorizationDigest: auth.digest}
	if disposition == "held" {
		record.Reason = auth.Reason
	}
	if err := signScholarGateReceipt(&record, ed25519.NewKeyFromSeed(seed)); err != nil {
		return ScholarGateReceipt{}, err
	}
	receipt = record.ScholarGateReceipt
	manifest, err := json.Marshal(record)
	if err != nil {
		return ScholarGateReceipt{}, err
	}
	if _, err := qtx.CreateWorkflowHumanGateAttempt(ctx, db.CreateWorkflowHumanGateAttemptParams{
		ID: attemptID, NodeID: node.ID, ClaimEpoch: node.ClaimEpoch + 1,
		CanonicalCommit: optionalText(auth.Target.PredecessorCommit),
		ArtifactDigest:  optionalText(receipt.ReceiptDigest), Manifest: manifest,
	}); err != nil {
		return ScholarGateReceipt{}, fmt.Errorf("record Scholar gate attempt: %w", err)
	}
	if disposition == "aborted" {
		return receipt, nil
	}
	if disposition == "held" {
		if _, err := qtx.CancelWorkflowNode(ctx, db.CancelWorkflowNodeParams{NodeID: node.ID, RunID: node.RunID}); err != nil {
			return ScholarGateReceipt{}, fmt.Errorf("hold Scholar gate: %w", err)
		}
		return receipt, nil
	}
	if _, err := qtx.CompleteWorkflowHumanGate(ctx, db.CompleteWorkflowHumanGateParams{
		AttemptID: attemptID, NodeID: node.ID, RunID: node.RunID,
	}); err != nil {
		return ScholarGateReceipt{}, fmt.Errorf("complete Scholar gate: %w", err)
	}
	if _, err := qtx.CreateWorkflowHumanGateResult(ctx, db.CreateWorkflowHumanGateResultParams{
		AttemptID: attemptID, NodeID: node.ID, CanonicalCommit: auth.Target.PredecessorCommit,
		ArtifactDigest: receipt.ReceiptDigest, Manifest: manifest,
	}); err != nil {
		return ScholarGateReceipt{}, fmt.Errorf("record accepted Scholar gate: %w", err)
	}
	if _, err := qtx.InsertWorkflowOutbox(ctx, db.InsertWorkflowOutboxParams{
		RunID: node.RunID, NodeID: node.ID, EventType: "workflow.node_accepted", Payload: manifest,
	}); err != nil {
		return ScholarGateReceipt{}, fmt.Errorf("release Scholar gate successors: %w", err)
	}
	return receipt, nil
}

func validatePublicationGate(node WorkflowNodeSpec) error {
	stage := strings.TrimPrefix(node.NodeKey, "gate-")
	path := scholarGateReviewedPath(node.PassageKey, stage)
	if node.NodeKey != "gate-"+stage || path == "" || !scholarGateSlug.MatchString(node.PassageKey) {
		return fmt.Errorf("Publication human gate %q has an invalid stage or passage", node.Key)
	}
	var contract scholarGateContract
	if err := strictPublicationContractJSON(node.OutputContract, &contract, "operation", "gate", "reviewed_path"); err != nil ||
		contract.Operation != scholarGateOperation || contract.Gate != node.NodeKey || contract.ReviewedPath != path {
		return fmt.Errorf("Publication human gate %q requires %s and the exact reviewed path", node.Key, scholarGateOperation)
	}
	return nil
}

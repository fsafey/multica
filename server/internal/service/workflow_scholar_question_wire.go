package service

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/multica-ai/multica/server/pkg/protocol"
)

const (
	ScholarQuestionTaskKind          = protocol.ScholarGraphQuestionTaskKind
	scholarQuestionAudience          = "multica.publication.workflow-question"
	scholarQuestionLead              = "72009bfa-056c-4817-8db4-114763f7a959"
	scholarQuestionReceiptDomain     = "multica.publication.workflow-question.receipt.v1\n"
	scholarQuestionAttestationDomain = "multica.publication.workflow-question.attestation.v1\n"
	scholarQuestionAttestationTTL    = time.Minute
)

var (
	ErrScholarQuestionUnauthorized = errors.New("Scholar graph question authorization denied")
	ErrScholarQuestionObsolete     = errors.New("Scholar graph question target is no longer current")
)

type scholarQuestionBinding struct {
	SchemaVersion      int               `json:"schema_version"`
	Operation          string            `json:"operation"`
	Target             scholarGateTarget `json:"target"`
	QuestionID         string            `json:"question_id"`
	ApplicationID      string            `json:"application_id"`
	QuestionGeneration int               `json:"question_generation"`
	ProposalID         string            `json:"proposal_id"`
	ProposalVersion    int               `json:"proposal_version"`
	ProposalDigest     string            `json:"proposal_digest"`
	AgentID            string            `json:"agent_id"`
}

type scholarQuestionAuthorization struct {
	scholarQuestionBinding
	Audience string `json:"audience"`
}

type scholarQuestionTaskEvidence struct {
	scholarQuestionBinding
	AuthorizationDigest string `json:"authorization_digest"`
}

type ScholarQuestionReceipt struct {
	scholarQuestionTaskEvidence
	TaskID          *string `json:"task_id"`
	Disposition     string  `json:"disposition"`
	DispatchedAt    *int64  `json:"dispatched_at"`
	ObservedAt      int64   `json:"observed_at"`
	EngineSignature string  `json:"engine_signature,omitempty"`
}

type ScholarQuestionAttestRequest struct {
	Action       string `json:"action"`
	RequestID    string `json:"request_id,omitempty"`
	AnswerDigest string `json:"answer_digest,omitempty"`
}

type ScholarQuestionAttestation struct {
	scholarQuestionTaskEvidence
	ScholarQuestionAttestRequest
	TaskID          string `json:"task_id"`
	IssuedAt        int64  `json:"issued_at"`
	ExpiresAt       int64  `json:"expires_at"`
	EngineSignature string `json:"engine_signature,omitempty"`
}

type ScholarQuestionLocator struct {
	Transport     string `json:"transport"`
	QuestionID    string `json:"question_id"`
	ApplicationID string `json:"application_id"`
	IssueID       string `json:"issue_id"`
	TaskID        string `json:"task_id"`
	WorkspaceID   string `json:"workspace_id"`
}

func verifyScholarQuestionEnvelope(envelope ScholarGateEnvelope, key ed25519.PublicKey) (scholarQuestionTaskEvidence, error) {
	var evidence scholarQuestionTaskEvidence
	if len(key) != ed25519.PublicKeySize ||
		len(envelope.Payload) > base64.RawURLEncoding.EncodedLen(maxScholarGatePayload) ||
		len(envelope.Signature) != base64.RawURLEncoding.EncodedLen(ed25519.SignatureSize) {
		return evidence, ErrScholarQuestionUnauthorized
	}
	raw, rawErr := base64.RawURLEncoding.Strict().DecodeString(envelope.Payload)
	signature, sigErr := base64.RawURLEncoding.Strict().DecodeString(envelope.Signature)
	if rawErr != nil || sigErr != nil || !ed25519.Verify(key, raw, signature) {
		return evidence, ErrScholarQuestionUnauthorized
	}
	var auth scholarQuestionAuthorization
	if err := strictScholarGateJSON(raw, &auth); err != nil || auth.Audience != scholarQuestionAudience ||
		!auth.scholarQuestionBinding.valid() {
		return evidence, ErrScholarQuestionUnauthorized
	}
	evidence.scholarQuestionBinding = auth.scholarQuestionBinding
	evidence.AuthorizationDigest = fmt.Sprintf("sha256:%x", sha256.Sum256(raw))
	return evidence, nil
}

func (binding scholarQuestionBinding) valid() bool {
	target := binding.Target
	for _, id := range []string{binding.QuestionID, binding.ApplicationID, binding.ProposalID,
		target.IssueID, target.RunID, target.NodeID} {
		if !canonicalScholarGateID(id) {
			return false
		}
	}
	return binding.SchemaVersion == 1 && binding.Operation == ScholarQuestionTaskKind &&
		binding.QuestionGeneration > 0 && binding.ProposalVersion > 0 &&
		scholarGateDigest.MatchString("sha256:"+binding.ProposalDigest) && binding.AgentID == scholarQuestionLead &&
		target.WorkspaceID == publicationWorkspaceID && target.ProjectID == publicationProjectID &&
		target.Generation > 0 && target.ClaimEpoch != nil && *target.ClaimEpoch >= 0 &&
		scholarGateSlug.MatchString(target.BookSlug) && scholarGateSlug.MatchString(target.PassageKey) &&
		scholarGateCommit.MatchString(target.PredecessorCommit) &&
		scholarGateDigest.MatchString(target.PredecessorArtifactDigest) &&
		target.ReviewedPath != "" && target.ReviewedPath == scholarGateReviewedPath(target.PassageKey, target.Stage)
}

func (request ScholarQuestionAttestRequest) valid() bool {
	switch request.Action {
	case "context":
		return request.RequestID == "" && request.AnswerDigest == ""
	case "answer":
		return canonicalScholarGateID(request.RequestID) && scholarGateDigest.MatchString(request.AnswerDigest)
	default:
		return false
	}
}

func signScholarQuestionWire(seed []byte, domain string, unsigned any) (string, error) {
	if len(seed) != ed25519.SeedSize {
		return "", ErrScholarGateNoSigner
	}
	raw, err := json.Marshal(unsigned)
	if err != nil {
		return "", err
	}
	// Decode into recursive maps to sort the nested target as well. UseNumber
	// preserves every integer in the signed graph and time fields.
	var fields map[string]any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&fields); err != nil {
		return "", err
	}
	delete(fields, "engine_signature")
	canonical, err := json.Marshal(fields)
	if err != nil {
		return "", err
	}
	message := append([]byte(domain), canonical...)
	return base64.RawURLEncoding.EncodeToString(ed25519.Sign(ed25519.NewKeyFromSeed(seed), message)), nil
}

func scholarQuestionSign(domain string, unsigned any) (string, error) {
	seed, err := base64.RawURLEncoding.Strict().DecodeString(os.Getenv("MULTICA_SCHOLAR_GATE_RECEIPT_SIGNING_KEY"))
	if err != nil {
		return "", ErrScholarGateNoSigner
	}
	return signScholarQuestionWire(seed, domain, unsigned)
}

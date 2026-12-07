package service

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"testing"
)

func TestScholarQuestionUsesPairedPythonWireFixture(t *testing.T) {
	var fixture struct {
		ScholarKey string `json:"scholar_test_public_key"`
		EngineKey  string `json:"engine_test_seed"`
		Dispatch   struct {
			Authorization ScholarGateEnvelope `json:"authorization"`
		} `json:"engine_dispatch_request"`
		Receipt  ScholarQuestionReceipt     `json:"engine_dispatch_response"`
		Obsolete ScholarQuestionReceipt     `json:"engine_obsolete_response"`
		Terminal ScholarQuestionReceipt     `json:"engine_terminal_response"`
		Context  ScholarQuestionAttestation `json:"engine_context_attest_response"`
		Answer   ScholarQuestionAttestation `json:"engine_answer_attest_response"`
	}
	raw, err := os.ReadFile("testdata/scholar_graph_question.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	decode := func(encoded string) []byte {
		t.Helper()
		decoded, err := base64.RawURLEncoding.DecodeString(encoded)
		if err != nil {
			t.Fatal(err)
		}
		return decoded
	}
	key := ed25519.PublicKey(decode(fixture.ScholarKey))
	evidence, err := verifyScholarQuestionEnvelope(fixture.Dispatch.Authorization, key)
	if err != nil || evidence.AuthorizationDigest != fixture.Receipt.AuthorizationDigest ||
		evidence.ApplicationID != fixture.Receipt.ApplicationID || evidence.Target.Stage != "05" {
		t.Fatalf("paired dispatch authorization was not admitted: %v", err)
	}
	if _, err := verifyScholarGateEnvelope(fixture.Dispatch.Authorization, key); !errors.Is(err, ErrScholarGateUnauthorized) {
		t.Fatal("question authorization was admitted as a gate decision")
	}
	for _, receipt := range []ScholarQuestionReceipt{fixture.Receipt, fixture.Obsolete, fixture.Terminal} {
		signed, err := signScholarQuestionWire(decode(fixture.EngineKey), scholarQuestionReceiptDomain, receipt)
		if err != nil || signed != receipt.EngineSignature {
			t.Fatalf("%s signature mismatch: %v", receipt.Disposition, err)
		}
	}
	for _, proof := range []ScholarQuestionAttestation{fixture.Context, fixture.Answer} {
		signed, err := signScholarQuestionWire(decode(fixture.EngineKey), scholarQuestionAttestationDomain, proof)
		if err != nil || signed != proof.EngineSignature {
			t.Fatalf("%s signature mismatch: %v", proof.Action, err)
		}
		if !proof.ScholarQuestionAttestRequest.valid() || proof.ExpiresAt-proof.IssuedAt != 60 {
			t.Fatalf("%s attestation has an invalid request or duration", proof.Action)
		}
	}
}

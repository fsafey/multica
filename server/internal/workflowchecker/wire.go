// Package workflowchecker defines the trusted integration callback fields.
package workflowchecker

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"regexp"
)

const (
	BindingDomain = "multica.publication.workflow-gate.checker-binding.v1\n"
	ProofDomain   = "multica.publication.workflow-gate.checker.v1\n"
)

var (
	Commit = regexp.MustCompile(`^[0-9a-f]{40}$`)
	Digest = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	Slug   = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)
)

type Scope struct {
	BookSlug   string `json:"book_slug"`
	PassageKey string `json:"passage_key"`
	Stage      string `json:"stage"`
}

type Result struct {
	ExitCode  int    `json:"exit_code"`
	GateCheck string `json:"gate_check"`
	Action    string `json:"action"`
	BookPhase string `json:"book_phase"`
	Scope     Scope  `json:"scope"`
}

type Observation struct {
	CheckerRevision      string `json:"checker_revision"`
	CheckerBundleSHA256  string `json:"checker_bundle_sha256"`
	CheckerSignalsSHA256 string `json:"checker_signals_sha256"`
	CheckerResult        Result `json:"checker_result"`
	TrustStateSHA256     string `json:"trust_state_sha256"`
}

type IntegrationReport struct {
	LeaseAttempt   int32       `json:"lease_attempt"`
	Observation    Observation `json:"observation"`
	Authentication string      `json:"authentication,omitempty"`
}

func StageForPredecessor(key string) string {
	switch key {
	case "terminology-02":
		return "02"
	case "revision-05":
		return "05"
	default:
		return ""
	}
}

type TrustBaseline struct {
	Digest       string `json:"digest"`
	SourceCommit string `json:"source_commit"`
	ApprovalRef  string `json:"approval_ref"`
}

var baselineReference = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9:/#._-]{7,159}$`)

func TrustedBaseline(book, digest string) (TrustBaseline, bool) {
	var configured map[string]TrustBaseline
	if json.Unmarshal([]byte(os.Getenv("MULTICA_SCHOLAR_CHECKER_TRUST_BASELINES")), &configured) != nil {
		return TrustBaseline{}, false
	}
	entry, found := configured[book]
	return entry, found && Digest.MatchString(digest) && entry.Digest == digest &&
		Commit.MatchString(entry.SourceCommit) && baselineReference.MatchString(entry.ApprovalRef)
}

func (o Observation) Eligible(scope Scope) bool {
	result := o.CheckerResult
	_, trusted := TrustedBaseline(scope.BookSlug, o.TrustStateSHA256)
	return (scope.Stage == "02" || scope.Stage == "05") && Slug.MatchString(scope.BookSlug) &&
		Slug.MatchString(scope.PassageKey) && result.Scope == scope && result.ExitCode == 0 &&
		result.GateCheck == "pass" && result.Action == "auto_promote" && result.BookPhase == "selective" &&
		Commit.MatchString(o.CheckerRevision) && o.CheckerRevision == os.Getenv("MULTICA_SCHOLAR_CHECKER_REVISION") &&
		Digest.MatchString(o.CheckerBundleSHA256) &&
		o.CheckerBundleSHA256 == os.Getenv("MULTICA_SCHOLAR_CHECKER_BUNDLE_SHA256") &&
		Digest.MatchString(o.CheckerSignalsSHA256) && trusted
}

func ReportAuthentication(eventID, commit string, report IntegrationReport) (string, error) {
	// An ordinary daemon-scoped token can also be issued for Remote MCP.
	// The integration checker deployment holds this separate credential.
	key, err := base64.RawURLEncoding.Strict().DecodeString(os.Getenv("MULTICA_SCHOLAR_CHECKER_REPORT_KEY"))
	if err != nil || len(key) != 32 {
		return "", errors.New("checker report credential unavailable")
	}
	report.Authentication = ""
	raw, err := json.Marshal(struct {
		EventID         string            `json:"event_id"`
		CanonicalCommit string            `json:"canonical_commit"`
		Report          IntegrationReport `json:"checker_report"`
	}{eventID, commit, report})
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte("multica.publication.workflow-gate.checker-report.v1\n"))
	_, _ = mac.Write(raw)
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

func VerifyReport(eventID, commit string, report IntegrationReport) bool {
	expected, err := ReportAuthentication(eventID, commit, report)
	return err == nil && hmac.Equal([]byte(expected), []byte(report.Authentication))
}

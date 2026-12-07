package service

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

func scholarGateTestAuthorization() scholarGateAuthorization {
	epoch := int64(0)
	return scholarGateAuthorization{
		SchemaVersion: 1, Audience: scholarGateAudience, Operation: scholarGateOperation,
		ApplicationID:   "00000000-0000-4000-8000-000000000004",
		DecisionID:      "00000000-0000-4000-8000-000000000005",
		ProposalID:      "00000000-0000-4000-8000-000000000006",
		ProposalVersion: 3, Verdict: "approved", ActorKind: "human",
		Target: scholarGateTarget{
			WorkspaceID: publicationWorkspaceID,
			ProjectID:   publicationProjectID,
			IssueID:     "00000000-0000-4000-8000-000000000001",
			RunID:       "00000000-0000-4000-8000-000000000002",
			NodeID:      "00000000-0000-4000-8000-000000000003",
			Generation:  1, ClaimEpoch: &epoch, BookSlug: "example-book", PassageKey: "example-passage", Stage: "10",
			PredecessorCommit:         strings.Repeat("a", 40),
			PredecessorArtifactDigest: "sha256:" + strings.Repeat("b", 64),
			ReviewedPath:              "pipeline-output/example-passage/09-publication-edit.md",
		},
	}
}

func scholarGateTestSign(t *testing.T, privateKey ed25519.PrivateKey, auth scholarGateAuthorization) ScholarGateEnvelope {
	t.Helper()
	raw, err := json.Marshal(auth)
	if err != nil {
		t.Fatal(err)
	}
	return ScholarGateEnvelope{
		Payload:   base64.RawURLEncoding.EncodeToString(raw),
		Signature: base64.RawURLEncoding.EncodeToString(ed25519.Sign(privateKey, raw)),
	}
}

func TestScholarGateVerifiesSealAndRefusesIneligibleVerdicts(t *testing.T) {
	publicKey, privateKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	valid := scholarGateTestAuthorization()
	sealed := scholarGateTestSign(t, privateKey, valid)
	if auth, err := verifyScholarGateEnvelope(sealed, publicKey); err != nil ||
		auth.DecisionID != valid.DecisionID || !scholarGateDigest.MatchString(auth.digest) {
		t.Fatalf("verify exact authorization: auth=%+v err=%v", auth, err)
	}
	for name, mutate := range map[string]func(*scholarGateAuthorization){
		"other audience":  func(a *scholarGateAuthorization) { a.Audience = "elsewhere" },
		"invalid project": func(a *scholarGateAuthorization) { a.Target.ProjectID = "other" },
		"wrong citation":  func(a *scholarGateAuthorization) { a.Target.ReviewedPath = "other.md" },
		"missing epoch":   func(a *scholarGateAuthorization) { a.Target.ClaimEpoch = nil },
		"service gate 10": func(a *scholarGateAuthorization) { a.ActorKind = "service" },
		"unattested service gate 02": func(a *scholarGateAuthorization) {
			a.ActorKind, a.Target.Stage = "service", "02"
			a.Target.ReviewedPath = scholarGateReviewedPath(a.Target.PassageKey, "02")
		},
		"unattested service gate 05": func(a *scholarGateAuthorization) {
			a.ActorKind, a.Target.Stage = "service", "05"
			a.Target.ReviewedPath = scholarGateReviewedPath(a.Target.PassageKey, "05")
		},
		"deferred": func(a *scholarGateAuthorization) { a.Verdict = "deferred" },
	} {
		t.Run(name, func(t *testing.T) {
			invalid := valid
			mutate(&invalid)
			_, err := verifyScholarGateEnvelope(scholarGateTestSign(t, privateKey, invalid), publicKey)
			if !errors.Is(err, ErrScholarGateUnauthorized) {
				t.Fatalf("invalid authorization accepted: %v", err)
			}
		})
	}
	replaced := strings.Replace(string(mustDecodeScholarGateTest(t, sealed.Payload)), "approved", "rejected", 1)
	sealed.Payload = base64.RawURLEncoding.EncodeToString([]byte(replaced))
	if _, err := verifyScholarGateEnvelope(sealed, publicKey); !errors.Is(err, ErrScholarGateUnauthorized) {
		t.Fatalf("tampered original authorization accepted: %v", err)
	}
}

func mustDecodeScholarGateTest(t *testing.T, encoded string) []byte {
	t.Helper()
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestScholarGateCannotUseCallerCredentialAsAuthority(t *testing.T) {
	auth := scholarGateTestAuthorization()
	service := &WorkflowService{}
	member := auth.ApplicationID
	workspace, run, node := util.MustParseUUID(auth.Target.WorkspaceID), util.MustParseUUID(auth.Target.RunID), util.MustParseUUID(auth.Target.NodeID)
	t.Setenv("MULTICA_SCHOLAR_GATE_BRIDGE_MEMBER_ID", member)
	t.Setenv("MULTICA_SCHOLAR_GATE_PUBLIC_KEY", "")
	if _, err := service.CompleteScholarGate(context.Background(), workspace, run, node, member, ScholarGateEnvelope{}); !errors.Is(err, ErrScholarGateUnauthorized) {
		t.Fatalf("configured caller without Scholar signature accepted: %v", err)
	}
	publicKey, privateKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("MULTICA_SCHOLAR_GATE_PUBLIC_KEY", base64.RawURLEncoding.EncodeToString(publicKey))
	if _, err := service.CompleteScholarGate(context.Background(), workspace, run, node, auth.DecisionID,
		scholarGateTestSign(t, privateKey, auth)); !errors.Is(err, ErrScholarGateUnauthorized) {
		t.Fatalf("valid signature under the wrong caller accepted: %v", err)
	}
	auth.Target.ProjectID = auth.DecisionID
	if _, err := service.CompleteScholarGate(context.Background(), workspace, run, node, member,
		scholarGateTestSign(t, privateKey, auth)); !errors.Is(err, ErrScholarGateUnauthorized) {
		t.Fatalf("a signed authorization outside Publication passed scope admission: %v", err)
	}
}

func TestScholarGateDispositionRequiresWaitingOrTerminalCancellation(t *testing.T) {
	auth := scholarGateTestAuthorization()
	node := db.WorkflowNode{State: "waiting_human"}
	for _, tc := range []struct {
		run, node, verdict, want string
		epoch                    int64
	}{
		{"running", "waiting_human", "approved", "released", 0},
		{"running", "waiting_human", "rejected", "held", 0},
		{"running", "waiting_human", "changes_requested", "held", 0},
		{"cancelled", "cancelled", "approved", "aborted", 0},
		{"paused", "waiting_human", "approved", "", 0},
		{"running", "cancelled", "approved", "", 0},
		{"cancelled", "cancelled", "approved", "", 1},
		{"running", "waiting_human", "approved", "", 1},
	} {
		t.Run(tc.run+"/"+tc.node+"/"+tc.verdict+fmt.Sprint(tc.epoch), func(t *testing.T) {
			node.State, node.ClaimEpoch, auth.Verdict = tc.node, tc.epoch, tc.verdict
			if got, err := scholarGateDisposition(db.WorkflowRun{Status: tc.run}, node, auth); got != tc.want || (err != nil) != (tc.want == "") {
				t.Fatalf("got %q (%v), want %q", got, err, tc.want)
			}
		})
	}
}

func TestScholarGateUsesPythonAuthorizationAndReceipt(t *testing.T) {
	raw, err := os.ReadFile("testdata/scholar_graph_python_fixture.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Authorization ScholarGateEnvelope `json:"authorization"`
		PublicKey     string              `json:"public_key"`
		Receipt       ScholarGateReceipt  `json:"receipt"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	key := ed25519.PublicKey(mustDecodeScholarGateTest(t, fixture.PublicKey))
	auth, err := verifyScholarGateEnvelope(fixture.Authorization, key)
	if err != nil {
		t.Fatalf("verify Python authorization: %v", err)
	}
	if auth.ApplicationID != fixture.Receipt.ApplicationID ||
		auth.DecisionID != fixture.Receipt.DecisionID ||
		auth.ProposalID != fixture.Receipt.ProposalID ||
		auth.Target.RunID != fixture.Receipt.RunID || auth.Target.NodeID != fixture.Receipt.NodeID {
		t.Fatalf("signed authorization does not match the Python receipt: %+v", fixture.Receipt)
	}
	manifest := scholarGateManifest{ScholarGateReceipt: fixture.Receipt, AuthorizationDigest: auth.digest}
	digest, err := scholarGateReceiptDigest(manifest)
	if err != nil || digest != fixture.Receipt.ReceiptDigest {
		t.Fatalf("Go digest %s (%v), Python digest %s", digest, err, fixture.Receipt.ReceiptDigest)
	}
	manifest.Disposition = "aborted"
	manifest.AttemptID = "00000000-0000-4000-8000-000000000110"
	seed := make([]byte, ed25519.SeedSize)
	for i := range seed {
		seed[i] = byte(255 - i)
	}
	signer := ed25519.NewKeyFromSeed(seed)
	if err := signScholarGateReceipt(&manifest, signer); err != nil {
		t.Fatal(err)
	}
	pub := signer.Public().(ed25519.PublicKey)
	message, err := scholarGateReceiptMessage(manifest.ScholarGateReceipt)
	if err != nil || !ed25519.Verify(pub, message, mustDecodeScholarGateTest(t, manifest.EngineSignature)) {
		t.Fatalf("verify engine signature: %v", err)
	}
	t.Logf("GO_GRAPH_RECEIPT_PUBLIC_KEY=%s", base64.RawURLEncoding.EncodeToString(pub))
	generated, err := json.Marshal(manifest.ScholarGateReceipt)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("GO_GRAPH_RECEIPT=%s", generated)

	forged := manifest
	forged.Disposition = "released"
	forged.ReceiptDigest, err = scholarGateReceiptDigest(forged)
	if err != nil {
		t.Fatal(err)
	}
	forgedMessage, err := scholarGateReceiptMessage(forged.ScholarGateReceipt)
	if err != nil {
		t.Fatal(err)
	}
	if ed25519.Verify(pub, forgedMessage, mustDecodeScholarGateTest(t, forged.EngineSignature)) {
		t.Fatal("bridge-computable digest admitted a forged engine disposition")
	}
}

func TestScholarGateReceiptDigestCanonicalizesReceipt(t *testing.T) {
	note := "Private reason for held correction"
	record := scholarGateManifest{
		ScholarGateReceipt:  ScholarGateReceipt{SchemaVersion: 1, ClaimEpoch: 123, Disposition: "held", ReceiptDigest: "ignored"},
		AuthorizationDigest: "sha256:source", Reason: &note,
	}
	got, err := scholarGateReceiptDigest(record)
	if err != nil {
		t.Fatal(err)
	}
	expectedJSON := `{"application_id":"","attempt_id":"","authorization_digest":"sha256:source","claim_epoch":123,"decision_id":"","disposition":"held","generation":0,"node_id":"","operation":"","predecessor_artifact_digest":"","predecessor_commit":"","proposal_id":"","run_id":"","schema_version":1,"verdict":""}`
	if want := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(expectedJSON))); got != want {
		t.Fatalf("receipt digest = %q, want %q", got, want)
	}
}

func publicationWorkflowTestSpec(t *testing.T) WorkflowGraphSpec {
	t.Helper()
	spec := validWorkflowGraphSpec()
	spec.WorkspaceID = util.MustParseUUID(publicationWorkspaceID)
	spec.ProjectID = util.MustParseUUID(publicationProjectID)
	spec.GraphKey = publicationGraphKey
	spec.GraphVersion = publicationGraphV3
	spec.Metadata = json.RawMessage(`{"book_slug":"example-book"}`)
	spec.Nodes = nil
	for name, step := range publicationWorkflowSteps {
		node := WorkflowNodeSpec{
			Key: "passage:" + name, PassageKey: "passage", NodeKey: name,
			IssueID: workflowTestUUID(11), ExecutorKind: step.kind,
		}
		for _, dep := range step.dependencies {
			node.DependsOn = append(node.DependsOn, "passage:"+dep)
		}
		switch step.kind {
		case "human_gate":
			stage := strings.TrimPrefix(name, "gate-")
			node.OutputContract = json.RawMessage(fmt.Sprintf(
				`{"operation":"scholar_decision_gate_v1","gate":%q,"reviewed_path":%q}`,
				name, scholarGateReviewedPath("passage", stage),
			))
		case "deterministic":
			node.OutputContract = json.RawMessage(`{
				"operation":"repository_command_v1",
				"command":["uv","run","tools/workflow-issue-log-join.py","--passage","passage"],
				"allowed_paths":["pipeline-output/passage/issue-log.md"], "timeout_seconds":60
			}`)
		case "agent":
			node.AgentID, node.RuntimePoolID = workflowTestUUID(4), workflowTestUUID(5)
			allowed, _ := publicationNodeOutputPaths(node, "example-book")
			raw, err := json.Marshal(map[string][]string{"allowed_paths": allowed})
			if err != nil {
				t.Fatal(err)
			}
			node.OutputContract = raw
		}
		spec.Nodes = append(spec.Nodes, node)
	}
	return spec
}

func TestPublicationWorkflowRejectsGateBypasses(t *testing.T) {
	if err := validateWorkflowGraph(publicationWorkflowTestSpec(t)); err != nil {
		t.Fatalf("valid Publication v3 graph refused: %v", err)
	}
	for _, test := range []struct {
		name string
		want string
		edit func(*WorkflowGraphSpec, int)
	}{
		{"legacy authority", scholarGateOperation, func(spec *WorkflowGraphSpec, gate int) {
			spec.Nodes[gate].OutputContract = json.RawMessage(`{"operation":"comment_gate_v1","gate":"gate-10"}`)
		}},
		{"imported verdict", "requires verified checkpoint provenance", func(spec *WorkflowGraphSpec, gate int) {
			spec.ImportedCheckpoints = []WorkflowImportedCheckpointSpec{
				{NodeKey: spec.Nodes[gate].Key, CanonicalCommit: "some-commit", ArtifactDigest: "some-digest"},
			}
		}},
		{"gate omitted", "must depend on", func(spec *WorkflowGraphSpec, gate int) {
			spec.Nodes = append(spec.Nodes[:gate], spec.Nodes[gate+1:]...)
			for i := range spec.Nodes {
				if spec.Nodes[i].NodeKey == "lead-10-finalize" {
					spec.Nodes[i].DependsOn = []string{"passage:lead-09-review"}
				}
			}
		}},
		{"gate skipped", "must depend on", func(spec *WorkflowGraphSpec, _ int) {
			for i := range spec.Nodes {
				if spec.Nodes[i].NodeKey == "lead-10-finalize" {
					spec.Nodes[i].DependsOn = []string{"passage:lead-09-review"}
				}
			}
		}},
		{"imported final", "requires verified checkpoint provenance", func(spec *WorkflowGraphSpec, _ int) {
			spec.ImportedCheckpoints = []WorkflowImportedCheckpointSpec{
				{NodeKey: "passage:lead-10-finalize", CanonicalCommit: "some-commit", ArtifactDigest: "some-digest"},
			}
		}},
		{"imported first successor", "requires verified checkpoint provenance", func(spec *WorkflowGraphSpec, _ int) {
			spec.ImportedCheckpoints = []WorkflowImportedCheckpointSpec{
				{NodeKey: "passage:translation-03-04", CanonicalCommit: "some-commit", ArtifactDigest: "some-digest"},
			}
		}},
		{"unverified pre-gate checkpoint", "requires verified checkpoint provenance", func(spec *WorkflowGraphSpec, _ int) {
			spec.ImportedCheckpoints = []WorkflowImportedCheckpointSpec{
				{NodeKey: "passage:lead-preparation", CanonicalCommit: strings.Repeat("a", 40), ArtifactDigest: "sha256:" + strings.Repeat("b", 64)},
			}
		}},
		{"later node rewrites approved glossary", "exact factory write paths", func(spec *WorkflowGraphSpec, _ int) {
			for i := range spec.Nodes {
				if spec.Nodes[i].NodeKey == "translation-03-04" {
					spec.Nodes[i].OutputContract = json.RawMessage(`{"allowed_paths":["pipeline-output/passage/03-t1-translation.md","pipeline-output/passage/04-translator-self-review.md","pipeline-output/passage/02-glossary.md"]}`)
				}
			}
		}},
		{"pre-gate final write", "exact factory write paths", func(spec *WorkflowGraphSpec, _ int) {
			for i := range spec.Nodes {
				if spec.Nodes[i].NodeKey == "lead-09-review" {
					spec.Nodes[i].OutputContract = json.RawMessage(`{"allowed_paths":["pipeline-output/passage/*"]}`)
				}
			}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			spec := publicationWorkflowTestSpec(t)
			for i, node := range spec.Nodes {
				if node.NodeKey == "gate-10" {
					test.edit(&spec, i)
					break
				}
			}
			if err := validateWorkflowGraph(spec); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("validate error = %v, want %q", err, test.want)
			}
		})
	}
}

// This test uses the existing workflow schema in the disposable service DB.
func TestScholarGateRaceWithRunCancellation(t *testing.T) {
	for _, scenario := range []string{"cancel-first", "held-first", "released-first", "concurrent"} {
		t.Run(scenario, func(t *testing.T) { verifyScholarGateCancellation(t, scenario) })
	}
}

func verifyScholarGateCancellation(t *testing.T, scenario string) {
	t.Helper()
	pool := newTaskClaimRacePool(t)
	ctx := context.Background()
	actor := "00000000-0000-4000-8000-000000000010"
	auth := scholarGateTestAuthorization()
	if scenario == "held-first" {
		reason := "Revise exact gate evidence."
		auth.Verdict, auth.Reason = "changes_requested", &reason
	}
	publicKey, privateKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("MULTICA_SCHOLAR_GATE_BRIDGE_MEMBER_ID", actor)
	t.Setenv("MULTICA_SCHOLAR_GATE_PUBLIC_KEY", base64.RawURLEncoding.EncodeToString(publicKey))

	runID := newWorkflowUUID()
	predecessorID := newWorkflowUUID()
	predecessorAttempt := newWorkflowUUID()
	gateID := newWorkflowUUID()
	successorID := newWorkflowUUID()
	auth.Target.RunID = util.UUIDToString(runID)
	auth.Target.NodeID = util.UUIDToString(gateID)
	workspaceID := util.MustParseUUID(auth.Target.WorkspaceID)
	issueID := util.MustParseUUID(auth.Target.IssueID)
	projectID := util.MustParseUUID(auth.Target.ProjectID)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`
		INSERT INTO workflow_run (id, workspace_id, project_id, anchor_issue_id, graph_key, graph_version, status, created_by, metadata)
		VALUES ($1, $2, $3, $4, $5, $6, 'running', $7, '{"book_slug":"example-book"}')
	`, runID, workspaceID, projectID, issueID, publicationGraphKey, publicationGraphV3, actor)
	t.Cleanup(func() {
		for _, statement := range []string{
			"DELETE FROM workflow_outbox WHERE run_id = $1",
			"DELETE FROM workflow_node_result WHERE node_id IN (SELECT id FROM workflow_node WHERE run_id = $1)",
			"DELETE FROM workflow_node_attempt WHERE node_id IN (SELECT id FROM workflow_node WHERE run_id = $1)",
			"DELETE FROM workflow_node_dependency WHERE node_id IN (SELECT id FROM workflow_node WHERE run_id = $1)",
			"DELETE FROM workflow_node WHERE run_id = $1",
			"DELETE FROM workflow_run WHERE id = $1",
		} {
			_, _ = pool.Exec(context.Background(), statement, runID)
		}
	})
	exec(`
		INSERT INTO workflow_node (id, run_id, issue_id, passage_key, node_key, executor_kind, state, output_contract) VALUES
		($1, $4, $5, 'example-passage', 'lead-09-review', 'deterministic', 'completed', '{}'),
		($2, $4, $5, 'example-passage', 'gate-10', 'human_gate', 'waiting_human',
		  '{"operation":"scholar_decision_gate_v1","gate":"gate-10","reviewed_path":"pipeline-output/example-passage/09-publication-edit.md"}'),
		($3, $4, $5, 'example-passage', 'lead-10-finalize', 'deterministic', 'pending', '{}')
	`, predecessorID, gateID, successorID, runID, issueID)
	exec(`
		INSERT INTO workflow_node_dependency (node_id, depends_on_node_id) VALUES ($1, $2), ($3, $1)
	`, gateID, predecessorID, successorID)
	exec(`
		INSERT INTO workflow_node_attempt (id, node_id, claim_epoch, daemon_id, status, lease_expires_at)
		VALUES ($1, $2, 1, 'fixture', 'integrated', now())
	`, predecessorAttempt, predecessorID)
	nativeDigest := strings.TrimPrefix(auth.Target.PredecessorArtifactDigest, "sha256:")
	exec(`
		INSERT INTO workflow_node_result (node_id, attempt_id, generation, claim_epoch, canonical_commit, artifact_digest)
		VALUES ($1, $2, 1, 1, $3, $4)
	`, predecessorID, predecessorAttempt, auth.Target.PredecessorCommit, nativeDigest)
	svc := NewWorkflowService(db.New(pool), pool)
	if _, err := svc.CompleteHumanGate(ctx, workspaceID, runID, gateID, newWorkflowUUID(), "approved", actor); err == nil ||
		!strings.Contains(err.Error(), "sealed Scholar decision") {
		t.Fatalf("legacy Publication endpoint reached comment processing: %v", err)
	}
	envelope := scholarGateTestSign(t, privateKey, auth)
	t.Setenv("MULTICA_SCHOLAR_GATE_RECEIPT_SIGNING_KEY", "")
	if _, err := svc.CompleteScholarGate(ctx, workspaceID, runID, gateID, actor, envelope); !errors.Is(err, ErrScholarGateNoSigner) {
		t.Fatalf("missing signer allowed a new mutation: %v", err)
	}
	t.Setenv("MULTICA_SCHOLAR_GATE_RECEIPT_SIGNING_KEY", base64.RawURLEncoding.EncodeToString(privateKey.Seed()))
	type completion struct {
		receipt ScholarGateReceipt
		err     error
	}
	apply := func() completion {
		receipt, err := svc.CompleteScholarGate(ctx, workspaceID, runID, gateID, actor, envelope)
		return completion{receipt, err}
	}
	cancel := func() error {
		_, err := svc.CancelRun(ctx, workspaceID, runID, actor)
		return err
	}
	var result completion
	var cancelErr error
	switch scenario {
	case "cancel-first":
		cancelErr = cancel()
		result = apply()
		if result.receipt.Disposition != "aborted" {
			t.Fatalf("unused cancelled target did not abort: %+v", result)
		}
	case "released-first":
		result = apply()
		cancelErr = cancel()
		if result.receipt.Disposition != "released" ||
			result.receipt.PredecessorArtifactDigest != auth.Target.PredecessorArtifactDigest {
			t.Fatalf("bare native bundle digest did not release the signed target: %+v", result)
		}
	case "held-first":
		result = apply()
		cancelErr = cancel()
		if result.receipt.Disposition != "held" {
			t.Fatalf("negative verdict did not hold target: %+v", result)
		}
	default:
		start := make(chan struct{})
		cancellation, first := make(chan error, 1), make(chan completion, 1)
		go func() { <-start; cancellation <- cancel() }()
		go func() { <-start; first <- apply() }()
		close(start)
		cancelErr, result = <-cancellation, <-first
	}
	if cancelErr != nil {
		t.Fatalf("cancel run: %v", cancelErr)
	}
	if result.err != nil {
		t.Fatalf("apply or abort: %v", result.err)
	}
	t.Setenv("MULTICA_SCHOLAR_GATE_RECEIPT_SIGNING_KEY", "")
	replay, err := svc.CompleteScholarGate(ctx, workspaceID, runID, gateID, actor, envelope)
	if err != nil || replay != result.receipt {
		t.Fatalf("exact receipt not replayed: %+v (%v), first %+v", replay, err, result.receipt)
	}
	var attempts, accepted, events int
	err = pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM workflow_node_attempt WHERE node_id = $1),
		       (SELECT count(*) FROM workflow_node_result WHERE node_id = $1),
		       (SELECT count(*) FROM workflow_outbox WHERE node_id = $1 AND event_type = 'workflow.node_accepted')
	`, gateID).Scan(&attempts, &accepted, &events)
	if err != nil || attempts != 1 {
		t.Fatalf("one recorded gate disposition required: attempts=%d err=%v", attempts, err)
	}
	switch replay.Disposition {
	case "released":
		if accepted != 1 || events != 1 {
			t.Fatalf("released gate has results=%d events=%d", accepted, events)
		}
	case "aborted", "held":
		if accepted != 0 || events != 0 {
			t.Fatalf("%s gate had effects: results=%d events=%d", replay.Disposition, accepted, events)
		}
		node, err := db.New(pool).GetWorkflowNode(ctx, gateID)
		if err != nil || node.ClaimEpoch != *auth.Target.ClaimEpoch || node.State != "cancelled" {
			t.Fatalf("terminal target discarded authorized epoch: %+v (%v)", node, err)
		}
		predecessor, err := db.New(pool).GetWorkflowHumanGateDependencyResult(ctx, gateID)
		if err != nil || predecessor.CanonicalCommit != auth.Target.PredecessorCommit ||
			predecessor.ArtifactDigest != nativeDigest {
			t.Fatalf("cancellation discarded predecessor proof: %+v (%v)", predecessor, err)
		}
	default:
		t.Fatalf("unexpected disposition: %s", replay.Disposition)
	}
}

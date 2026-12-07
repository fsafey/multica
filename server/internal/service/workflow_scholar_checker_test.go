package service

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/multica-ai/multica/server/internal/util"
	"github.com/multica-ai/multica/server/internal/workflowchecker"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

func TestScholarCheckerIntegrationProofAndServiceGate(t *testing.T) {
	if os.Getenv("DATABASE_URL") == "" {
		t.Skip("set DATABASE_URL to a disposable workflow database")
	}
	ctx := context.Background()
	pool := newTaskClaimRacePool(t)
	queries := db.New(pool)
	svc := NewWorkflowService(queries, pool)
	authorization := scholarGateTestAuthorization()
	authorization.ActorKind = "service"
	run, predecessor, attempt, gate, event, runtime := newWorkflowUUID(), newWorkflowUUID(), newWorkflowUUID(), newWorkflowUUID(), newWorkflowUUID(), newWorkflowUUID()
	workspace := util.MustParseUUID(publicationWorkspaceID)
	issue := util.MustParseUUID(authorization.Target.IssueID)
	project := util.MustParseUUID(publicationProjectID)
	member := "00000000-0000-4000-8000-000000000010"
	daemon := "trusted-checker-fixture"
	t.Setenv("MULTICA_SCHOLAR_GATE_BRIDGE_MEMBER_ID", member)
	t.Setenv("MULTICA_SCHOLAR_CHECKER_PRODUCER_MEMBER_ID", member)
	t.Setenv("MULTICA_SCHOLAR_CHECKER_DAEMON_ID", daemon)
	t.Setenv("MULTICA_SCHOLAR_CHECKER_REPORT_KEY", base64.RawURLEncoding.EncodeToString(make([]byte, 32)))
	scholarSeed, engineSeed := make([]byte, 32), make([]byte, 32)
	for i := range scholarSeed {
		scholarSeed[i], engineSeed[i] = byte(i), byte(i+32)
	}
	scholar := ed25519.NewKeyFromSeed(scholarSeed)
	t.Setenv("MULTICA_SCHOLAR_GATE_PUBLIC_KEY", base64.RawURLEncoding.EncodeToString(scholar.Public().(ed25519.PublicKey)))
	t.Setenv("MULTICA_SCHOLAR_GATE_RECEIPT_SIGNING_KEY", base64.RawURLEncoding.EncodeToString(engineSeed))

	stage, book, passage := "05", "chamran", "p-001"
	commit := strings.Repeat("a", 40)
	observation := workflowchecker.Observation{
		CheckerRevision: strings.Repeat("b", 40), CheckerBundleSHA256: "sha256:" + strings.Repeat("c", 64),
		CheckerSignalsSHA256: "sha256:" + strings.Repeat("d", 64), TrustStateSHA256: "sha256:" + strings.Repeat("e", 64),
		CheckerResult: workflowchecker.Result{GateCheck: "pass", Action: "auto_promote", BookPhase: "selective",
			Scope: workflowchecker.Scope{BookSlug: book, PassageKey: passage, Stage: stage}},
	}
	// The offline paired invocation can hand this test the real trusted Ruby observation.
	if path := os.Getenv("MULTICA_CHECKER_TEST_OBSERVATION"); path != "" {
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var exported struct {
			Commit      string
			Observation workflowchecker.Observation
		}
		if err := json.Unmarshal(body, &exported); err != nil {
			t.Fatal(err)
		}
		commit, observation = exported.Commit, exported.Observation
	}
	t.Setenv("MULTICA_SCHOLAR_CHECKER_REVISION", observation.CheckerRevision)
	t.Setenv("MULTICA_SCHOLAR_CHECKER_BUNDLE_SHA256", observation.CheckerBundleSHA256)
	statePins, _ := json.Marshal(map[string]workflowchecker.TrustBaseline{book: {
		Digest: observation.TrustStateSHA256, SourceCommit: commit, ApprovalRef: "fixture:verified-human-gate-history",
	}})
	t.Setenv("MULTICA_SCHOLAR_CHECKER_TRUST_BASELINES", string(statePins))
	authorization.Target.RunID = util.UUIDToString(run)
	authorization.Target.NodeID = util.UUIDToString(gate)
	authorization.Target.Stage, authorization.Target.BookSlug, authorization.Target.PassageKey = stage, book, passage
	authorization.Target.PredecessorCommit = commit
	authorization.Target.ReviewedPath = scholarGateReviewedPath(passage, stage)
	authorization.ProposalDigest = strings.Repeat("f", 64)
	contract, _ := json.Marshal(scholarGateContract{
		Operation: scholarGateOperation, Gate: "gate-05", ReviewedPath: authorization.Target.ReviewedPath,
	})
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO workflow_run (id,workspace_id,project_id,anchor_issue_id,graph_key,graph_version,status,created_by,metadata)
		VALUES ($1,$2,$3,$4,$5,$6,'running',$7,'{"book_slug":"chamran"}')`,
		run, workspace, project, issue, publicationGraphKey, publicationGraphV3, member)
	t.Cleanup(func() {
		for _, query := range []string{
			"DELETE FROM workflow_outbox WHERE run_id=$1",
			"DELETE FROM workflow_node_result WHERE node_id IN (SELECT id FROM workflow_node WHERE run_id=$1)",
			"DELETE FROM workflow_node_attempt WHERE node_id IN (SELECT id FROM workflow_node WHERE run_id=$1)",
			"DELETE FROM workflow_node_dependency WHERE node_id IN (SELECT id FROM workflow_node WHERE run_id=$1)",
			"DELETE FROM workflow_node WHERE run_id=$1", "DELETE FROM workflow_run WHERE id=$1",
		} {
			_, _ = pool.Exec(ctx, query, run)
		}
	})
	exec(`INSERT INTO workflow_node (id,run_id,issue_id,passage_key,node_key,executor_kind,state,claim_epoch,current_attempt_id)
		VALUES ($1,$2,$3,'p-001','revision-05','agent','submitted',1,$4)`, predecessor, run, issue, attempt)
	exec(`INSERT INTO workflow_node (id,run_id,issue_id,passage_key,node_key,executor_kind,state,output_contract)
		VALUES ($1,$2,$3,'p-001','gate-05','human_gate','pending',$4)`, gate, run, issue, contract)
	exec(`INSERT INTO workflow_node_dependency (node_id,depends_on_node_id) VALUES ($1,$2)`, gate, predecessor)
	exec(`INSERT INTO workflow_node_attempt (id,node_id,claim_epoch,daemon_id,status,lease_expires_at,artifact_digest)
		VALUES ($1,$2,1,'producer','submitted',now()+interval '2 minutes',$3)`,
		attempt, predecessor, strings.TrimPrefix(authorization.Target.PredecessorArtifactDigest, "sha256:"))
	exec(`INSERT INTO workflow_outbox (id,run_id,node_id,event_type,status,attempt_count,claimed_daemon_id,claimed_runtime_id,claimed_at,lease_expires_at)
		VALUES ($1,$2,$3,'workflow.artifact_submitted','processing',2,$4,$5,now(),now()+interval '2 minutes')`,
		event, run, predecessor, daemon, runtime)
	_, outputPaths := publicationNodeOutputPaths(WorkflowNodeSpec{
		ExecutorKind: "agent", NodeKey: "revision-05", PassageKey: passage,
	}, book)
	reportCompletion := func(who string, report workflowchecker.IntegrationReport) error {
		_, err := svc.AcceptIntegratedResult(ctx, event, predecessor, attempt, 1, commit, outputPaths,
			WorkflowCheckerCompletion{DaemonID: who, Report: report})
		return err
	}
	finish := func(who string, count int32) error {
		report := workflowchecker.IntegrationReport{LeaseAttempt: count, Observation: observation}
		var err error
		report.Authentication, err = workflowchecker.ReportAuthentication(util.UUIDToString(event), commit, report)
		if err != nil {
			t.Fatal(err)
		}
		return reportCompletion(who, report)
	}
	if err := reportCompletion(daemon, workflowchecker.IntegrationReport{LeaseAttempt: 2, Observation: observation}); !errors.Is(err, ErrScholarCheckerUnauthorized) {
		t.Fatalf("daemon identity alone authorized checker evidence: %v", err)
	}
	for _, invalid := range []struct {
		who   string
		count int32
	}{{"producer", 2}, {daemon, 1}} {
		if err := finish(invalid.who, invalid.count); !errors.Is(err, ErrScholarCheckerUnauthorized) {
			t.Fatalf("untrusted or reclaimed callback was not refused: %v", err)
		}
	}
	waitBlocked := func(holderPID int32) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			var blocked bool
			if err := pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))", holderPID).Scan(&blocked); err != nil {
				t.Fatal(err)
			}
			if blocked {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("checker completion never waited for the lock")
	}
	holder, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Rollback(ctx)
	if err := queries.WithTx(holder).AcquireWorkflowClaimLock(ctx); err != nil {
		t.Fatal(err)
	}
	var holderPID int32
	if err := holder.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&holderPID); err != nil {
		t.Fatal(err)
	}
	waiting := make(chan error, 1)
	go func() { waiting <- finish(daemon, 2) }()
	waitBlocked(holderPID)
	if _, err := holder.Exec(ctx, "UPDATE workflow_outbox SET attempt_count=3 WHERE id=$1", event); err != nil {
		t.Fatal(err)
	}
	if err := holder.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-waiting; !errors.Is(err, ErrScholarCheckerUnauthorized) {
		t.Fatalf("a callback queued before reassignment retained its authority: %v", err)
	}

	blockNode, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer blockNode.Rollback(ctx)
	if _, err := blockNode.Exec(ctx, "SELECT id FROM workflow_node WHERE id=$1 FOR UPDATE", predecessor); err != nil {
		t.Fatal(err)
	}
	if err := blockNode.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&holderPID); err != nil {
		t.Fatal(err)
	}
	exec("UPDATE workflow_outbox SET lease_expires_at=clock_timestamp()+interval '2 seconds' WHERE id=$1", event)
	go func() { waiting <- finish(daemon, 3) }()
	waitBlocked(holderPID)
	for {
		var live bool
		if err := pool.QueryRow(ctx, "SELECT lease_expires_at>clock_timestamp() FROM workflow_outbox WHERE id=$1", event).Scan(&live); err != nil {
			t.Fatal(err)
		}
		if !live {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := blockNode.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-waiting; !errors.Is(err, ErrScholarCheckerUnavailable) {
		t.Fatalf("lease expiry during the integration write was not fenced: %v", err)
	}
	var results int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM workflow_node_result WHERE node_id=$1", predecessor).Scan(&results); err != nil || results != 0 {
		t.Fatalf("expired checker callback partially integrated: %d %v", results, err)
	}
	exec("UPDATE workflow_outbox SET lease_expires_at=clock_timestamp()+interval '2 minutes' WHERE id=$1", event)
	if err := finish(daemon, 3); err != nil {
		t.Fatal(err)
	}
	if err := finish(daemon, 3); err != nil {
		t.Fatalf("exact integration replay failed: %v", err)
	}
	if _, err := svc.ProcessOutbox(ctx, 2); err != nil {
		t.Fatal(err)
	}

	now := time.Now().Unix()
	binding := checkerBinding{checkerProposal: checkerProposal{
		SchemaVersion: 1, ProposalID: authorization.ProposalID, ProposalVersion: authorization.ProposalVersion,
		ProposalDigest: authorization.ProposalDigest, Target: authorization.Target,
	}, Operation: "scholar_graph_checker_binding_v1", IssuedAt: now, ExpiresAt: now + 120}
	raw, err := json.Marshal(binding)
	if err != nil {
		t.Fatal(err)
	}
	challenge := ScholarGateEnvelope{Payload: base64.RawURLEncoding.EncodeToString(raw),
		Signature: base64.RawURLEncoding.EncodeToString(ed25519.Sign(scholar, append([]byte(workflowchecker.BindingDomain), raw...)))}
	proof, err := svc.IssueScholarCheckerProof(ctx, workspace, run, gate, member, "", "", challenge)
	if err != nil {
		t.Fatal(err)
	}
	if path := os.Getenv("MULTICA_CHECKER_TEST_PROOF"); path != "" {
		wire, err := json.Marshal(proof)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, wire, 0600); err != nil {
			t.Fatal(err)
		}
	}
	repeat, err := svc.IssueScholarCheckerProof(ctx, workspace, run, gate, member, "", "", challenge)
	if err != nil || repeat != proof {
		t.Fatalf("proof replay was not stable: %v", err)
	}
	authorization.CheckerProof = &proof
	invalid := authorization
	invalid.ProposalDigest = strings.Repeat("0", 64)
	if _, err := svc.CompleteScholarGate(ctx, workspace, run, gate, member, scholarGateTestSign(t, scholar, invalid)); !errors.Is(err, ErrScholarCheckerUnauthorized) {
		t.Fatalf("proof authorized a different proposal digest: %v", err)
	}
	seal := scholarGateTestSign(t, scholar, authorization)
	receipt, err := svc.CompleteScholarGate(ctx, workspace, run, gate, member, seal)
	if err != nil || receipt.Disposition != "released" {
		t.Fatalf("exact checker service gate did not release: %+v %v", receipt, err)
	}
	t.Setenv("MULTICA_SCHOLAR_GATE_RECEIPT_SIGNING_KEY", "")
	replay, err := svc.CompleteScholarGate(ctx, workspace, run, gate, member, seal)
	if err != nil || replay != receipt {
		t.Fatalf("released receipt did not replay with signer held: %+v %v", replay, err)
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM workflow_outbox WHERE run_id=$1 AND event_type=$2", run, checkerObservationEvent).Scan(&count); err != nil || count != 1 {
		t.Fatalf("expected one immutable checker observation: %d %v", count, err)
	}
}

package service

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/multica-ai/multica/server/internal/events"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

func TestScholarQuestionNativeTaskIsInformational(t *testing.T) {
	ctx := context.Background()
	pool := sharedTestPool(t)
	queries := db.New(pool)
	owner, runtimeID, issueID, anchor, runID, gateID, predecessorID, attemptID, taskID :=
		newWorkflowUUID(), newWorkflowUUID(), newWorkflowUUID(), newWorkflowUUID(), newWorkflowUUID(),
		newWorkflowUUID(), newWorkflowUUID(), newWorkflowUUID(), newWorkflowUUID()
	ws, project := util.MustParseUUID(publicationWorkspaceID), util.MustParseUUID(publicationProjectID)
	lead := util.MustParseUUID(scholarQuestionLead)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	created, err := pool.Exec(ctx, `
		INSERT INTO workspace (id, name, slug, issue_prefix)
		VALUES ($1, 'Scholar question fixture', 'scholar-question-fixture', 'SQF')
		ON CONFLICT (id) DO NOTHING
	`, ws)
	if err != nil {
		t.Fatal(err)
	}
	if created.RowsAffected() != 1 {
		t.Skip("Publication identity is already present; requires a disposable service DB")
	}
	t.Cleanup(func() {
		for _, entry := range []struct {
			sql  string
			args []any
		}{
			{"DELETE FROM workflow_outbox WHERE run_id = $1", []any{runID}},
			{"DELETE FROM workflow_node_result WHERE node_id IN (SELECT id FROM workflow_node WHERE run_id = $1)", []any{runID}},
			{"DELETE FROM workflow_node_attempt WHERE node_id IN (SELECT id FROM workflow_node WHERE run_id = $1)", []any{runID}},
			{"DELETE FROM workflow_node_dependency WHERE node_id IN (SELECT id FROM workflow_node WHERE run_id = $1)", []any{runID}},
			{"DELETE FROM workflow_node WHERE run_id = $1", []any{runID}},
			{"DELETE FROM workflow_run WHERE id = $1", []any{runID}},
			{"DELETE FROM agent_task_queue WHERE id = $1", []any{taskID}},
			{"DELETE FROM workspace WHERE id = $1", []any{ws}},
			{`DELETE FROM "user" WHERE id = $1`, []any{owner}},
		} {
			if _, err := pool.Exec(context.Background(), entry.sql, entry.args...); err != nil {
				t.Error(err)
			}
		}
	})
	exec(`INSERT INTO "user" (id, name, email) VALUES ($1, 'Fixture', $2)`, owner, util.UUIDToString(owner)+"@example.invalid")
	exec(`INSERT INTO project (id, workspace_id, title) VALUES ($1, $2, 'Publication fixture')`, project, ws)
	exec(`
		INSERT INTO issue (id, workspace_id, project_id, number, creator_type, creator_id, title, status, parent_issue_id)
		VALUES ($1,$3,$4,1,'member',$5,'Anchor','todo',NULL),
		       ($2,$3,$4,2,'member',$5,'Passage','in_review',$1)
	`, anchor, issueID, ws, project, owner)
	exec(`
		INSERT INTO agent_runtime (id, workspace_id, name, runtime_mode, provider, status, visibility, last_seen_at, owner_id)
		VALUES ($1, $2, 'question fixture', 'local', 'multica_daemon', 'online', 'public', now(), $3)
	`, runtimeID, ws, owner)
	exec(`
		INSERT INTO agent (id, workspace_id, name, runtime_mode, runtime_id, owner_id)
		VALUES ($1, $2, 'pub-translation-lead', 'local', $3, $4)
	`, lead, ws, runtimeID, owner)
	exec(`
		INSERT INTO workflow_run (id, workspace_id, project_id, anchor_issue_id, graph_key, graph_version, status, created_by, metadata)
		VALUES ($1,$2,$3,$4,$5,$6,'running',$7,'{"book_slug":"example-book"}')
	`, runID, ws, project, anchor, publicationGraphKey, publicationGraphV3, owner)
	exec(`
		INSERT INTO workflow_node (id,run_id,issue_id,passage_key,node_key,executor_kind,state,output_contract)
		VALUES ($1,$3,$4,'example-passage','lead-09-review','deterministic','completed','{}'),
		       ($2,$3,$4,'example-passage','gate-10','human_gate','waiting_human',
		        '{"operation":"scholar_decision_gate_v1","gate":"gate-10","reviewed_path":"pipeline-output/example-passage/09-publication-edit.md"}')
	`, predecessorID, gateID, runID, issueID)
	exec("INSERT INTO workflow_node_dependency (node_id,depends_on_node_id) VALUES ($1,$2)", gateID, predecessorID)
	exec(`
		INSERT INTO workflow_node_attempt (id,node_id,claim_epoch,daemon_id,status,lease_expires_at)
		VALUES ($1,$2,1,'fixture','integrated',now())
	`, attemptID, predecessorID)

	target := scholarGateTestAuthorization().Target
	target.RunID, target.NodeID, target.IssueID = util.UUIDToString(runID), util.UUIDToString(gateID), util.UUIDToString(issueID)
	exec(`
		INSERT INTO workflow_node_result (node_id,attempt_id,generation,claim_epoch,canonical_commit,artifact_digest)
		VALUES ($1,$2,1,1,$3,$4)
	`, predecessorID, attemptID, target.PredecessorCommit, strings.TrimPrefix(target.PredecessorArtifactDigest, "sha256:"))
	auth := scholarQuestionAuthorization{
		Audience: scholarQuestionAudience,
		scholarQuestionBinding: scholarQuestionBinding{
			SchemaVersion: 1, Operation: ScholarQuestionTaskKind, Target: target,
			QuestionID: util.UUIDToString(newWorkflowUUID()), ApplicationID: util.UUIDToString(taskID),
			QuestionGeneration: 1, ProposalID: util.UUIDToString(newWorkflowUUID()), ProposalVersion: 2,
			ProposalDigest: strings.Repeat("c", 64), AgentID: scholarQuestionLead,
		},
	}
	public, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	signer := base64.RawURLEncoding.EncodeToString(private.Seed())
	t.Setenv("MULTICA_SCHOLAR_GATE_BRIDGE_MEMBER_ID", util.UUIDToString(owner))
	t.Setenv("MULTICA_SCHOLAR_GATE_PUBLIC_KEY", base64.RawURLEncoding.EncodeToString(public))
	t.Setenv("MULTICA_SCHOLAR_GATE_RECEIPT_SIGNING_KEY", signer)
	raw, err := json.Marshal(auth)
	if err != nil {
		t.Fatal(err)
	}
	envelope := ScholarGateEnvelope{
		Payload:   base64.RawURLEncoding.EncodeToString(raw),
		Signature: base64.RawURLEncoding.EncodeToString(ed25519.Sign(private, raw)),
	}
	workflow := NewWorkflowService(queries, pool)
	tasks := NewTaskService(queries, pool, nil, events.New())
	dispatch := func(observe bool) (ScholarQuestionReceipt, error) {
		return workflow.DispatchScholarQuestion(ctx, ws, runID, gateID, util.UUIDToString(owner), envelope, observe)
	}
	if _, err := dispatch(true); !errors.Is(err, ErrScholarQuestionMissing) {
		t.Fatalf("missing native task observation was not unavailable: %v", err)
	}
	receipt, err := dispatch(false)
	if err != nil || receipt.TaskID == nil || *receipt.TaskID != auth.ApplicationID || receipt.Disposition != "dispatched" {
		t.Fatalf("dispatch did not queue exact question: %+v (%v)", receipt, err)
	}
	if replay, err := dispatch(false); err != nil || replay.EngineSignature != receipt.EngineSignature {
		t.Fatalf("dispatch replay did not retain a single task: %+v (%v)", replay, err)
	}
	claim := db.ClaimAgentTaskParams{AgentID: lead, RuntimeID: runtimeID, PrepareLeaseSecs: 60, RuntimeStaleSecs: 90}
	if _, err := queries.ClaimAgentTask(ctx, claim); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("older daemon claimed informational work: %v", err)
	}
	claim.AllowScholarQuestions = true
	native, err := queries.ClaimAgentTask(ctx, claim)
	if err != nil {
		t.Fatal(err)
	}
	locator, revision, reviewed, err := ScholarQuestionClaimLocator(native)
	if err != nil || locator.ApplicationID != auth.ApplicationID || revision != target.PredecessorCommit || reviewed != target.ReviewedPath ||
		native.WorkflowNodeID.Valid || native.WorkflowAttemptID.Valid || native.WorkflowClaimEpoch.Valid {
		t.Fatalf("invalid informational claim: %+v (%v)", locator, err)
	}
	if _, err := tasks.StartTask(ctx, native.ID); !errors.Is(err, ErrScholarQuestionUnauthorized) {
		t.Fatalf("older start path was not refused: %v", err)
	}
	start := db.LockAgentTaskStartClaimParams{ID: native.ID, RuntimeID: runtimeID, DispatchedAt: native.DispatchedAt}
	if _, err := tasks.StartTaskForClaim(ctx, start, TaskStartCapabilities{ScholarGraphQuestion: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := workflow.AttestScholarQuestion(ctx, ws, native.ID, util.UUIDToString(newWorkflowUUID()), scholarQuestionLead,
		ScholarQuestionAttestRequest{Action: "context"}); !errors.Is(err, ErrScholarQuestionUnauthorized) {
		t.Fatalf("wrong task token was not refused: %v", err)
	}
	proof, err := workflow.AttestScholarQuestion(ctx, ws, native.ID, auth.ApplicationID, scholarQuestionLead,
		ScholarQuestionAttestRequest{Action: "answer", RequestID: util.UUIDToString(newWorkflowUUID()), AnswerDigest: "sha256:" + strings.Repeat("a", 64)})
	if err != nil || proof.ExpiresAt-proof.IssuedAt != 60 || proof.AuthorizationDigest != receipt.AuthorizationDigest {
		t.Fatalf("running task proof did not bind answer and locator: %+v (%v)", proof, err)
	}
	select {
	case <-time.After(time.Until(time.Unix(receipt.ObservedAt+1, 0).Add(10 * time.Millisecond))):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	observation, err := dispatch(true)
	if err != nil || observation.DispatchedAt == nil || *observation.DispatchedAt != *receipt.DispatchedAt ||
		observation.ObservedAt <= receipt.ObservedAt || observation.Disposition != "dispatched" {
		t.Fatalf("observation did not carry a fresh timestamp: %+v (%v)", observation, err)
	}
	if _, err := workflow.CancelRun(ctx, ws, runID, util.UUIDToString(owner)); err != nil {
		t.Fatal(err)
	}
	if _, err := workflow.AttestScholarQuestion(ctx, ws, native.ID, auth.ApplicationID, scholarQuestionLead,
		ScholarQuestionAttestRequest{Action: "context"}); !errors.Is(err, ErrScholarQuestionObsolete) {
		t.Fatalf("cancelled target obtained new context: %v", err)
	}
	if _, err := workflow.AttestScholarQuestion(ctx, ws, native.ID, auth.ApplicationID, scholarQuestionLead,
		ScholarQuestionAttestRequest{Action: "answer", RequestID: proof.RequestID, AnswerDigest: proof.AnswerDigest}); !errors.Is(err, ErrScholarQuestionObsolete) {
		t.Fatalf("cancelled target obtained late answer proof: %v", err)
	}
	obsolete, err := dispatch(true)
	if err != nil || obsolete.TaskID == nil || *obsolete.TaskID != auth.ApplicationID ||
		obsolete.DispatchedAt == nil || *obsolete.DispatchedAt != *receipt.DispatchedAt || obsolete.Disposition != "obsolete" {
		t.Fatalf("obsolete observation lost native dispatch identity: %+v (%v)", obsolete, err)
	}
	final, changed, err := tasks.CompleteTaskWithTransition(ctx, taskID, []byte(`{"output":"private question answer"}`),
		"resume-pointer", "", "", false, "", "")
	if err != nil || !changed || final.SessionID.Valid || strings.Contains(string(final.Result), "private") {
		t.Fatalf("informational completion exposed output/session: %+v (%v)", final, err)
	}
	var taskCount, comments, attempts, results, accepted int
	var issueStatus string
	err = pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM agent_task_queue WHERE issue_id=$1)::int,
		       (SELECT count(*) FROM comment WHERE issue_id=$1)::int,
		       (SELECT count(*) FROM workflow_node_attempt WHERE node_id=$2)::int,
		       (SELECT count(*) FROM workflow_node_result WHERE node_id=$2)::int,
		       (SELECT count(*) FROM workflow_outbox WHERE node_id=$2 AND event_type='workflow.node_accepted')::int,
		       (SELECT status FROM issue WHERE id=$1)
	`, issueID, gateID).Scan(&taskCount, &comments, &attempts, &results, &accepted, &issueStatus)
	if err != nil || taskCount != 1 || comments != 0 || attempts != 0 || results != 0 || accepted != 0 || issueStatus != "in_review" {
		t.Fatalf("question mutated graph or issue: tasks=%d comments=%d attempts=%d results=%d accepted=%d status=%q error=%v",
			taskCount, comments, attempts, results, accepted, issueStatus, err)
	}
}

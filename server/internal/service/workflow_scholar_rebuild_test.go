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

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

func mustScholarRebuild[T any](t *testing.T, value T, err error) T {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func seedRebuildRun(t *testing.T, ctx context.Context, pool *pgxpool.Pool, svc *WorkflowService) db.WorkflowRun {
	t.Helper()
	spec := publicationWorkflowTestSpec(t)
	spec.CreatedBy = newWorkflowUUID()
	spec.IntegrationPoolID = newWorkflowUUID()
	issue := newWorkflowUUID()
	for i := range spec.Nodes {
		spec.Nodes[i].IssueID = issue
		if spec.Nodes[i].ExecutorKind == "agent" {
			spec.Nodes[i].RuntimePoolID = spec.IntegrationPoolID
		}
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO runtime_pool(id,workspace_id,name,created_by)
		VALUES($1,$2,$3,$4)`, spec.IntegrationPoolID, spec.WorkspaceID, "rebuild test "+util.UUIDToString(issue), spec.CreatedBy); err != nil {
		t.Fatal(err)
	}
	var created db.WorkflowRun
	if err := svc.runInTx(ctx, func(q *db.Queries) error {
		var err error
		created, err = createWorkflowRunLocked(ctx, q, spec)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return created
}

func rebuildTestNodes(t *testing.T, ctx context.Context, q *db.Queries, run pgtype.UUID) map[string]db.WorkflowNode {
	t.Helper()
	rows, err := q.ListWorkflowNodes(ctx, run)
	nodes := make(map[string]db.WorkflowNode)
	for _, node := range mustScholarRebuild(t, rows, err) {
		nodes[node.NodeKey] = node
	}
	return nodes
}

func integrateRebuildTestNode(t *testing.T, ctx context.Context, pool *pgxpool.Pool, svc *WorkflowService,
	node db.WorkflowNode, revision string) db.WorkflowNodeResult {
	t.Helper()
	attempt, event, epoch := newWorkflowUUID(), newWorkflowUUID(), node.ClaimEpoch+1
	seed := []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO workflow_node_attempt (id,node_id,claim_epoch,daemon_id,status,lease_expires_at,artifact_digest,manifest)
		 VALUES ($1,$2,$3,'fixture-integration','submitted',now()+interval '1 minute',$4,'{}')`,
			[]any{attempt, node.ID, epoch, strings.Repeat("b", 64)}},
		{`UPDATE workflow_node SET state='submitted',claim_epoch=$2,current_attempt_id=$3 WHERE id=$1 AND state='ready'`,
			[]any{node.ID, epoch, attempt}},
		{`INSERT INTO workflow_outbox (id,run_id,node_id,event_type,payload,status)
		 VALUES ($1,$2,$3,'workflow.artifact_submitted','{}','processing')`,
			[]any{event, node.RunID, node.ID}},
	}
	for _, change := range seed {
		tag, err := pool.Exec(ctx, change.sql, change.args...)
		if err != nil || tag.RowsAffected() != 1 {
			t.Fatalf("seed submitted fixture for %s in state %s: %v (%v)", node.NodeKey, node.State, err, tag)
		}
	}
	_, required := publicationNodeOutputPaths(WorkflowNodeSpec{NodeKey: node.NodeKey, PassageKey: node.PassageKey}, "example-book")
	outcome, err := svc.AcceptIntegratedResult(ctx, event, node.ID, attempt, epoch, revision, required)
	outcome = mustScholarRebuild(t, outcome, err)
	count, err := svc.ProcessOutbox(ctx, 20)
	if err != nil || count < 1 {
		t.Fatalf("release integrated predecessor: count=%d err=%v", count, err)
	}
	return outcome
}

func makeTestGateIntent(run db.WorkflowRun, gate db.WorkflowNode, predecessor db.WorkflowNodeResult,
	verdict string) scholarGateAuthorization {
	auth := scholarGateTestAuthorization()
	auth.ApplicationID = util.UUIDToString(newWorkflowUUID())
	auth.DecisionID = util.UUIDToString(newWorkflowUUID())
	auth.ProposalID = util.UUIDToString(newWorkflowUUID())
	auth.Verdict = verdict
	why := "Revise the passage against the source evidence."
	auth.Reason = &why
	auth.Target.RunID, auth.Target.NodeID = util.UUIDToString(run.ID), util.UUIDToString(gate.ID)
	auth.Target.IssueID = util.UUIDToString(gate.IssueID)
	auth.Target.PassageKey, auth.Target.Stage = gate.PassageKey, strings.TrimPrefix(gate.NodeKey, "gate-")
	auth.Target.ReviewedPath = scholarGateReviewedPath(auth.Target.PassageKey, auth.Target.Stage)
	auth.Target.Generation, auth.Target.ClaimEpoch = gate.Generation, &gate.ClaimEpoch
	auth.Target.PredecessorCommit, auth.Target.PredecessorArtifactDigest = predecessor.CanonicalCommit, scholarWireArtifactDigest(predecessor.ArtifactDigest)
	return auth
}

func signTestRebuild(t *testing.T, intent scholarRebuildIntent, key ed25519.PrivateKey) ScholarGateEnvelope {
	t.Helper()
	raw, err := json.Marshal(intent)
	mustScholarRebuild(t, raw, err)
	return ScholarGateEnvelope{Payload: base64.RawURLEncoding.EncodeToString(raw),
		Signature: base64.RawURLEncoding.EncodeToString(ed25519.Sign(key, raw))}
}

func TestScholarRebuildRerunsPredecessorAndPreservesGateHistory(t *testing.T) {
	if os.Getenv("DATABASE_URL") == "" {
		t.Skip("explicit disposable database required")
	}
	for _, scenario := range []string{"held_in_place", "aborted_replacement", "obsolete_question"} {
		t.Run(scenario, func(t *testing.T) {
			mode := scenario
			if scenario == "obsolete_question" {
				mode = "aborted_replacement"
			}
			ctx := context.Background()
			pool := newTaskClaimRacePool(t)
			q := db.New(pool)
			svc := NewWorkflowService(q, pool)
			member := util.UUIDToString(newWorkflowUUID())
			public, key, err := ed25519.GenerateKey(nil)
			if err != nil {
				t.Fatal(err)
			}
			_, engine, err := ed25519.GenerateKey(nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Setenv("MULTICA_SCHOLAR_GATE_BRIDGE_MEMBER_ID", member)
			t.Setenv("MULTICA_SCHOLAR_GATE_PUBLIC_KEY", base64.RawURLEncoding.EncodeToString(public))
			t.Setenv("MULTICA_SCHOLAR_GATE_RECEIPT_SIGNING_KEY", base64.RawURLEncoding.EncodeToString(engine.Seed()))
			run := seedRebuildRun(t, ctx, pool, svc)
			nodes := func(runID pgtype.UUID) map[string]db.WorkflowNode { return rebuildTestNodes(t, ctx, q, runID) }
			integrate := func(key string, revision string) db.WorkflowNodeResult {
				return integrateRebuildTestNode(t, ctx, pool, svc, nodes(run.ID)[key], revision)
			}
			integrate("lead-preparation", strings.Repeat("a", 40))
			term := integrate("terminology-02", strings.Repeat("c", 40))
			gate02 := nodes(run.ID)["gate-02"]
			approved := makeTestGateIntent(run, gate02, term, "approved")
			res, err := svc.CompleteScholarGate(ctx, run.WorkspaceID, run.ID, gate02.ID, member, scholarGateTestSign(t, key, approved))
			if result := mustScholarRebuild(t, res, err); result.Disposition != "released" {
				t.Fatalf("previous gate was not released: %+v", result)
			}
			count, err := svc.ProcessOutbox(ctx, 20)
			if mustScholarRebuild(t, count, err) < 1 {
				t.Fatal("release prior reviewed gate")
			}
			integrate("translation-03-04", strings.Repeat("d", 40))
			previous := integrate("revision-05", strings.Repeat("e", 40))
			gate := nodes(run.ID)["gate-05"]
			previousVerdict := "changes_requested"
			if mode == "aborted_replacement" {
				cancelled, err := svc.CancelRun(ctx, run.WorkspaceID, run.ID, member)
				if mustScholarRebuild(t, cancelled, err).Status != "cancelled" {
					t.Fatal("origin run was not cancelled")
				}
				previousVerdict = "approved"
			}
			oldAuth := makeTestGateIntent(run, gate, previous, previousVerdict)
			oldEnvelope := scholarGateTestSign(t, key, oldAuth)
			var oldReceipt ScholarGateReceipt
			if scenario != "obsolete_question" {
				receipt, err := svc.CompleteScholarGate(ctx, run.WorkspaceID, run.ID, gate.ID, member, oldEnvelope)
				oldReceipt = mustScholarRebuild(t, receipt, err)
			}
			intent := scholarRebuildIntent{
				scholarRebuildBinding: scholarRebuildBinding{
					SchemaVersion: 1, OperationID: util.UUIDToString(newWorkflowUUID()), OperatorProfileID: util.UUIDToString(newWorkflowUUID()),
					Mode: mode, PreviousProposalID: oldAuth.ProposalID, PreviousDecisionID: &oldAuth.DecisionID,
					PreviousApplicationID: oldAuth.ApplicationID, PreviousGateReceiptDigest: &oldReceipt.ReceiptDigest, PreviousTarget: oldAuth.Target,
				},
				Audience: scholarRebuildAudience, Operation: scholarRebuildRequest, ItemID: util.UUIDToString(newWorkflowUUID()),
				Reason: "Rebuild this exact reviewed passage.", PreviousProposalVersion: 1, PreviousProposalDigest: strings.Repeat("2", 64),
			}
			if scenario == "obsolete_question" {
				questionID := util.UUIDToString(newWorkflowUUID())
				receipt := &ScholarQuestionReceipt{
					scholarQuestionTaskEvidence: scholarQuestionTaskEvidence{
						scholarQuestionBinding: scholarQuestionBinding{
							SchemaVersion: 1, Operation: ScholarQuestionTaskKind, Target: oldAuth.Target,
							QuestionID: questionID, ApplicationID: oldAuth.ApplicationID, QuestionGeneration: 1,
							ProposalID: oldAuth.ProposalID, ProposalVersion: intent.PreviousProposalVersion,
							ProposalDigest: intent.PreviousProposalDigest, AgentID: scholarQuestionLead,
						},
						AuthorizationDigest: "sha256:" + strings.Repeat("1", 64),
					},
					Disposition: "obsolete", ObservedAt: 1796572800,
				}
				signature, err := signScholarQuestionWire(engine.Seed(), scholarQuestionReceiptDomain, receipt)
				receipt.EngineSignature = mustScholarRebuild(t, signature, err)
				digest, err := scholarRebuildQuestionReceiptDigest(receipt)
				intent.PreviousDecisionID, intent.PreviousGateReceiptDigest = nil, nil
				intent.ObsoleteQuestionReceipt = receipt
				intent.PreviousQuestion = &scholarQuestionRebuildOrigin{
					QuestionID: questionID, ApplicationID: oldAuth.ApplicationID, ObsoleteReceiptDigest: mustScholarRebuild(t, digest, err),
				}
			}
			rebuild := signTestRebuild(t, intent, key)
			if scenario == "aborted_replacement" {
				setOriginDaemon := func(daemon string) {
					tag, err := pool.Exec(ctx, `UPDATE workflow_node_attempt SET daemon_id=$2 WHERE node_id=$1`, gate02.ID, daemon)
					if err != nil || tag.RowsAffected() != 1 {
						t.Fatalf("seed checkpoint origin %s: %v (%v)", daemon, err, tag)
					}
				}
				setOriginDaemon("legacy-import")
				if _, err := svc.RequestScholarRebuild(ctx, run.WorkspaceID, run.ID, gate.ID, member, rebuild); !errors.Is(err, ErrScholarRebuildConflict) {
					t.Fatalf("unverified legacy checkpoint was not rejected: %v", err)
				}
				setOriginDaemon("human-gate")
			}
			started, err := svc.RequestScholarRebuild(ctx, run.WorkspaceID, run.ID, gate.ID, member, rebuild)
			started = mustScholarRebuild(t, started, err)
			if started.State != "preparing" || started.Proof != nil {
				t.Fatalf("premature proof: %+v", started)
			}
			newRunID := util.MustParseUUID(started.RunID)
			if (mode == "held_in_place") != sameUUID(run.ID, newRunID) {
				t.Fatalf("wrong replacement run: %+v", started)
			}
			replayed, err := svc.RequestScholarRebuild(ctx, run.WorkspaceID, run.ID, gate.ID, member, rebuild)
			if got := mustScholarRebuild(t, replayed, err); got.RunID != started.RunID || got.NodeID != started.NodeID {
				t.Fatalf("different replay: %+v", got)
			}
			if scenario != "obsolete_question" {
				prior, err := svc.CompleteScholarGate(ctx, run.WorkspaceID, run.ID, gate.ID, member, oldEnvelope)
				if got := mustScholarRebuild(t, prior, err); got.ReceiptDigest != oldReceipt.ReceiptDigest {
					t.Fatal("old graph receipt did not replay")
				}
			}
			newNodes := nodes(newRunID)
			if newNodes["revision-05"].State != "ready" || newNodes["gate-05"].State != "pending" ||
				newNodes["lead-resolution-06"].State != "pending" || newNodes["gate-02"].State != "completed" {
				t.Fatalf("wrong replacement readiness: predecessor=%s gate=%s successor=%s prefix gate=%s",
					newNodes["revision-05"].State, newNodes["gate-05"].State, newNodes["lead-resolution-06"].State, newNodes["gate-02"].State)
			}
			oldIntegrated, err := q.GetScholarRebuildAttempt(ctx, previous.AttemptID)
			mustScholarRebuild(t, oldIntegrated, err)
			if mode == "aborted_replacement" {
				imported, err := q.GetWorkflowNodeResult(ctx, newNodes["gate-02"].ID)
				imported = mustScholarRebuild(t, imported, err)
				var lineage scholarCheckpointImport
				if err := json.Unmarshal(imported.Manifest, &lineage); err != nil || lineage.Origin.NodeID != util.UUIDToString(gate02.ID) ||
					lineage.Origin.GateReceiptDigest != res.ReceiptDigest {
					t.Fatalf("missing reviewed import provenance: %+v %v", lineage, err)
				}
			}
			replacementPredecessor := newNodes["revision-05"]
			if scenario == "obsolete_question" {
				tag, err := pool.Exec(ctx, `UPDATE workflow_node SET state='failed' WHERE id=$1`, replacementPredecessor.ID)
				if err != nil || tag.RowsAffected() != 1 {
					t.Fatalf("seed failed replacement attempt: %v (%v)", err, tag)
				}
				observed, err := svc.ReadScholarRebuild(ctx, run.WorkspaceID, run.ID, gate.ID, intent.OperationID)
				observed = mustScholarRebuild(t, observed, err)
				if observed.State != "attention" || observed.Proof != nil ||
					observed.PredecessorNodeID != util.UUIDToString(replacementPredecessor.ID) {
					t.Fatalf("failed predecessor was not actionable: %+v", observed)
				}
				retried, err := svc.RetryNode(ctx, newRunID, replacementPredecessor.ID, "", "", member)
				replacementPredecessor = mustScholarRebuild(t, retried, err)
				observed, err = svc.ReadScholarRebuild(ctx, run.WorkspaceID, run.ID, gate.ID, intent.OperationID)
				observed = mustScholarRebuild(t, observed, err)
				if observed.State != "preparing" || observed.Proof != nil {
					t.Fatalf("live retry did not resume preparation: %+v", observed)
				}
			}
			integrated := integrateRebuildTestNode(t, ctx, pool, svc, replacementPredecessor, strings.Repeat("f", 40))
			ready, err := svc.ReadScholarRebuild(ctx, run.WorkspaceID, run.ID, gate.ID, intent.OperationID)
			ready = mustScholarRebuild(t, ready, err)
			if ready.State != "ready" || ready.Proof == nil || ready.Proof.ReplacementTarget.PredecessorCommit != integrated.CanonicalCommit ||
				ready.Proof.ReplacementPredecessorAttemptID != util.UUIDToString(integrated.AttemptID) {
				t.Fatalf("proof did not identify the integrated replacement: %+v", ready)
			}
			wire, err := json.Marshal(map[string]any{
				"authorization": rebuild,
				"proof":         ready.Proof,
				"public_key":    base64.RawURLEncoding.EncodeToString(engine.Public().(ed25519.PublicKey)),
			})
			t.Logf("GO_REBUILD_WIRE=%s", mustScholarRebuild(t, wire, err))
			if nodes(newRunID)["lead-resolution-06"].State != "pending" {
				t.Fatal("recovery released positive successor")
			}
			if _, err := svc.AcceptIntegratedResult(ctx, newWorkflowUUID(), previous.NodeID, previous.AttemptID, previous.ClaimEpoch,
				previous.CanonicalCommit, nil); mode == "held_in_place" && (err == nil || errors.Is(err, ErrScholarGateUnauthorized)) {
				t.Fatalf("old predecessor attempt still accepted: %v", err)
			}
			currentRun, err := q.GetWorkflowRun(ctx, newRunID)
			nextGate := nodes(newRunID)["gate-05"]
			newAuth := makeTestGateIntent(mustScholarRebuild(t, currentRun, err), nextGate, integrated, "approved")
			released, err := svc.CompleteScholarGate(ctx, run.WorkspaceID, newRunID, nextGate.ID, member, scholarGateTestSign(t, key, newAuth))
			if mustScholarRebuild(t, released, err).Disposition != "released" {
				t.Fatal("new graph gate did not accept its own fresh verdict")
			}
			processed, err := svc.ProcessOutbox(ctx, 20)
			if mustScholarRebuild(t, processed, err) < 1 || nodes(newRunID)["lead-resolution-06"].State != "ready" {
				t.Fatal("fresh verdict did not release the positive successor")
			}
		})
	}
}

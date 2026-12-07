-- name: GetScholarRebuildOperation :one
SELECT * FROM workflow_outbox
WHERE run_id = @run_id AND node_id = @node_id
  AND event_type = 'workflow.scholar_rebuild'
  AND payload->>'operation_id' = @operation_id::text;

-- name: ScholarRebuildHasCompetingWorkflow :one
SELECT count(*) > 0 AS has_competing_workflow
FROM workflow_node n JOIN workflow_run r ON r.id = n.run_id
WHERE n.issue_id = @issue_id AND n.run_id <> @previous_run_id
  AND r.workspace_id = @workspace_id AND r.project_id = @project_id
  AND r.status IN ('running', 'paused');

-- name: ScholarRebuildHasActiveWriteTask :one
SELECT count(*) > 0 AS has_active_write_task
FROM agent_task_queue
WHERE issue_id = @issue_id AND status IN ('queued', 'dispatched', 'running', 'waiting_local_directory')
  AND trigger_evidence_kind IS DISTINCT FROM 'scholar_graph_question_v1';

-- name: GetScholarGateHistoricalAttempt :one
SELECT * FROM workflow_node_attempt
WHERE node_id = @node_id AND claim_epoch = @claim_epoch
  AND daemon_id = 'human-gate' AND status = 'integrated';

-- name: GetScholarRebuildIntegratedPredecessor :one
SELECT result.*
FROM workflow_node_dependency dependency
JOIN workflow_node predecessor ON predecessor.id = dependency.depends_on_node_id
JOIN workflow_node_result result
  ON result.node_id = predecessor.id AND result.generation = predecessor.generation
  AND result.attempt_id = predecessor.current_attempt_id AND result.claim_epoch = predecessor.claim_epoch
WHERE dependency.node_id = @gate_id AND predecessor.state = 'completed';

-- name: GetScholarRebuildAttempt :one
SELECT * FROM workflow_node_attempt WHERE id = @id AND status = 'integrated';

-- name: RemoveScholarRebuildResultProjection :execrows
DELETE FROM workflow_node_result
WHERE node_id = @node_id AND generation = @generation AND attempt_id = @attempt_id;

-- name: ResetScholarRebuildNode :one
UPDATE workflow_node n
SET generation = n.generation + 1,
    claim_epoch = greatest(n.claim_epoch, coalesce((
        SELECT max(a.claim_epoch) FROM workflow_node_attempt a WHERE a.node_id = n.id
    ), n.claim_epoch)) + 1,
    current_attempt_id = NULL,
    state = @new_state::text,
    ready_at = CASE WHEN @new_state::text = 'ready' THEN now() ELSE NULL END,
    stealable_at = CASE WHEN @new_state::text = 'ready' THEN now() ELSE NULL END,
    started_at = NULL,
    completed_at = NULL,
    updated_at = now()
WHERE n.id = @node_id AND n.run_id = @run_id AND n.generation = @old_generation
  AND n.claim_epoch = @old_epoch AND n.state = @old_state
RETURNING *;

-- name: CreateScholarRebuildImportAttempt :one
INSERT INTO workflow_node_attempt (
    id, node_id, claim_epoch, daemon_id, status, lease_expires_at,
    base_commit, result_commit, artifact_digest, manifest, started_at, submitted_at, completed_at
)
VALUES (
    @id, @node_id, 1, 'scholar-rebuild-import', 'integrated', now(),
    @canonical_commit, @canonical_commit, @artifact_digest, @manifest, now(), now(), now()
)
RETURNING *;

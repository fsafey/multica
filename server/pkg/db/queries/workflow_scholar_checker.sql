-- name: LockWorkflowCheckerIntegration :one
SELECT id, node_id, run_id, status, event_type, attempt_count, claimed_at, claimed_daemon_id, claimed_runtime_id
FROM workflow_outbox WHERE id = $1 FOR UPDATE;

-- name: WorkflowCheckerIntegrationLeaseLive :one
SELECT coalesce(lease_expires_at > clock_timestamp(), false)::boolean
FROM workflow_outbox WHERE id = $1;

-- name: GetWorkflowCheckerObservation :one
SELECT payload FROM workflow_outbox
WHERE node_id = @node_id
  AND event_type = 'workflow.scholar_checker_observed'
  AND payload->>'predecessor_attempt_id' = sqlc.arg(predecessor_attempt_id)::text
ORDER BY created_at DESC LIMIT 1;

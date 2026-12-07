package service

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

type scholarCheckpointOrigin struct {
	RunID             string `json:"run_id"`
	NodeID            string `json:"node_id"`
	NodeKey           string `json:"node_key"`
	Generation        int32  `json:"generation"`
	ClaimEpoch        int64  `json:"claim_epoch"`
	AttemptID         string `json:"attempt_id"`
	CanonicalCommit   string `json:"canonical_commit"`
	ArtifactDigest    string `json:"artifact_digest"`
	ManifestDigest    string `json:"manifest_digest"`
	GateReceiptDigest string `json:"gate_receipt_digest,omitempty"`
}

type scholarCheckpointImport struct {
	Origin   scholarCheckpointOrigin `json:"origin"`
	Evidence json.RawMessage         `json:"evidence"`
}

func scholarRebuildSpec(ctx context.Context, q *db.Queries, run db.WorkflowRun, gate db.WorkflowNode,
	actor pgtype.UUID) (WorkflowGraphSpec, map[string]db.WorkflowNode, error) {
	spec := WorkflowGraphSpec{
		WorkspaceID: run.WorkspaceID, ProjectID: run.ProjectID, AnchorIssueID: run.AnchorIssueID,
		GraphKey: run.GraphKey, GraphVersion: run.GraphVersion, IntegrationPoolID: run.IntegrationPoolID,
		WIPLimit: run.WipLimit, HumanGateLimit: run.HumanGateLimit, InputDigest: run.InputDigest.String,
		LawDigest: run.LawDigest.String, Metadata: run.Metadata, CreatedBy: actor,
	}
	all, err := q.ListWorkflowNodes(ctx, run.ID)
	if err != nil {
		return spec, nil, err
	}
	nodes := make(map[string]db.WorkflowNode)
	keysByID := make(map[pgtype.UUID]string)
	for _, node := range all {
		if sameUUID(node.IssueID, gate.IssueID) {
			if _, found := nodes[node.NodeKey]; found {
				return spec, nil, ErrScholarRebuildConflict
			}
			nodes[node.NodeKey] = node
			keysByID[node.ID] = node.PassageKey + ":" + node.NodeKey
		}
	}
	for _, node := range all {
		key, found := keysByID[node.ID]
		if !found {
			continue
		}
		nodeSpec := WorkflowNodeSpec{
			Key: key, IssueID: node.IssueID, PassageKey: node.PassageKey, NodeKey: node.NodeKey,
			ExecutorKind: node.ExecutorKind, AgentID: node.AgentID, RuntimePoolID: node.RuntimePoolID,
			Priority: node.Priority, PreferredDaemonID: node.PreferredDaemonID.String,
			InputDigest: node.InputDigest.String, LawDigest: node.LawDigest.String,
			OutputContract: node.OutputContract, MaxAttempts: node.MaxAttempts,
		}
		dependencies, err := q.ListWorkflowNodeDependencies(ctx, node.ID)
		if err != nil {
			return spec, nil, err
		}
		for _, dependency := range dependencies {
			depKey, found := keysByID[dependency.DependsOnNodeID]
			if !found {
				return spec, nil, ErrScholarRebuildConflict
			}
			nodeSpec.DependsOn = append(nodeSpec.DependsOn, depKey)
		}
		resources, err := q.ListWorkflowNodeResources(ctx, node.ID)
		if err != nil {
			return spec, nil, err
		}
		for _, resource := range resources {
			nodeSpec.Resources = append(nodeSpec.Resources, WorkflowResourceSpec{Key: resource.ResourceKey, Mode: resource.Mode})
		}
		spec.Nodes = append(spec.Nodes, nodeSpec)
	}
	if err := validateWorkflowGraph(spec); err != nil {
		return spec, nil, fmt.Errorf("verify Publication recovery topology: %w", err)
	}
	return spec, nodes, nil
}

func checkScholarRecoveryDependents(ctx context.Context, q *db.Queries, spec WorkflowGraphSpec,
	nodes map[string]db.WorkflowNode, gate db.WorkflowNode) error {
	active, err := q.ScholarRebuildHasActiveWriteTask(ctx, gate.IssueID)
	if err != nil {
		return err
	}
	if active {
		return ErrScholarRebuildConflict
	}
	blocked := map[string]bool{gate.PassageKey + ":" + gate.NodeKey: true}
	for updated := true; updated; {
		updated = false
		for _, node := range spec.Nodes {
			if blocked[node.Key] {
				continue
			}
			for _, dependency := range node.DependsOn {
				if !blocked[dependency] {
					continue
				}
				prior := nodes[node.NodeKey]
				if (prior.State != "pending" && prior.State != "cancelled") || prior.CurrentAttemptID.Valid {
					return ErrScholarRebuildConflict
				}
				blocked[node.Key] = true
				updated = true
				break
			}
		}
	}
	return nil
}

func rebuildHeldScholarGate(ctx context.Context, q *db.Queries, gate db.WorkflowNode,
	previous db.WorkflowNodeResult) (db.WorkflowNode, error) {
	predecessor, err := q.GetWorkflowNode(ctx, previous.NodeID)
	if err != nil {
		return db.WorkflowNode{}, err
	}
	if predecessor.NodeKey != publicationWorkflowSteps[gate.NodeKey].dependencies[0] ||
		!sameUUID(predecessor.RunID, gate.RunID) || !sameUUID(predecessor.IssueID, gate.IssueID) ||
		predecessor.State != "completed" || predecessor.ExecutorKind == "human_gate" {
		return db.WorkflowNode{}, ErrScholarRebuildConflict
	}
	// The operation's audit record retains the complete previous result. Its
	// integrated attempt is immutable. Only the one-per-node projection resets.
	count, err := q.RemoveScholarRebuildResultProjection(ctx, db.RemoveScholarRebuildResultProjectionParams{
		NodeID: predecessor.ID, Generation: previous.Generation, AttemptID: previous.AttemptID,
	})
	if err != nil || count != 1 {
		return db.WorkflowNode{}, ErrScholarRebuildConflict
	}
	reset, err := q.ResetScholarRebuildNode(ctx, db.ResetScholarRebuildNodeParams{
		NodeID: predecessor.ID, RunID: gate.RunID, OldGeneration: predecessor.Generation,
		OldEpoch: predecessor.ClaimEpoch, OldState: predecessor.State, NewState: "ready",
	})
	if err != nil {
		return db.WorkflowNode{}, err
	}
	if err := resolveWorkflowSuccessorInputDigests(ctx, q, []db.WorkflowNode{reset}); err != nil {
		return db.WorkflowNode{}, err
	}
	return q.ResetScholarRebuildNode(ctx, db.ResetScholarRebuildNodeParams{
		NodeID: gate.ID, RunID: gate.RunID, OldGeneration: gate.Generation, OldEpoch: gate.ClaimEpoch,
		OldState: gate.State, NewState: "pending",
	})
}

func scholarCheckpointPrefix(nodeKey string) []string {
	seen := make(map[string]bool)
	var ordered []string
	var visit func(string)
	visit = func(key string) {
		if seen[key] {
			return
		}
		seen[key] = true
		for _, dependency := range publicationWorkflowSteps[key].dependencies {
			visit(dependency)
		}
		ordered = append(ordered, key)
	}
	for _, dependency := range publicationWorkflowSteps[nodeKey].dependencies {
		visit(dependency)
	}
	return ordered
}

func checkedScholarCheckpoint(ctx context.Context, q *db.Queries, node db.WorkflowNode,
	signer ed25519.PrivateKey) (scholarCheckpointImport, error) {
	var checkpoint scholarCheckpointImport
	if node.State != "completed" || !node.CurrentAttemptID.Valid {
		return checkpoint, ErrScholarRebuildConflict
	}
	result, err := q.GetWorkflowNodeResult(ctx, node.ID)
	if err != nil {
		return checkpoint, err
	}
	if result.Generation != node.Generation || result.ClaimEpoch != node.ClaimEpoch ||
		!sameUUID(result.AttemptID, node.CurrentAttemptID) || !scholarGateCommit.MatchString(result.CanonicalCommit) ||
		scholarWireArtifactDigest(result.ArtifactDigest) == "" {
		return checkpoint, ErrScholarRebuildConflict
	}
	attempt, err := q.GetScholarRebuildAttempt(ctx, result.AttemptID)
	if err != nil {
		return checkpoint, err
	}
	if !sameUUID(attempt.NodeID, node.ID) || attempt.ClaimEpoch != result.ClaimEpoch ||
		scholarWireArtifactDigest(attempt.ArtifactDigest.String) != scholarWireArtifactDigest(result.ArtifactDigest) ||
		attempt.DaemonID == "legacy-import" {
		return checkpoint, ErrScholarRebuildConflict
	}
	checkpoint = scholarCheckpointImport{
		Origin: scholarCheckpointOrigin{
			RunID: util.UUIDToString(node.RunID), NodeID: util.UUIDToString(node.ID), NodeKey: node.NodeKey,
			Generation: result.Generation, ClaimEpoch: result.ClaimEpoch, AttemptID: util.UUIDToString(result.AttemptID),
			CanonicalCommit: result.CanonicalCommit, ArtifactDigest: result.ArtifactDigest,
			ManifestDigest: fmt.Sprintf("sha256:%x", sha256.Sum256(result.Manifest)),
		},
		Evidence: result.Manifest,
	}
	var inherited scholarCheckpointImport
	if attempt.DaemonID == "scholar-rebuild-import" {
		if json.Unmarshal(result.Manifest, &inherited) != nil || inherited.Origin.NodeKey != node.NodeKey ||
			inherited.Origin.CanonicalCommit != result.CanonicalCommit ||
			inherited.Origin.ArtifactDigest != result.ArtifactDigest || len(inherited.Evidence) == 0 {
			return checkpoint, ErrScholarRebuildConflict
		}
		checkpoint.Evidence = inherited.Evidence
	}
	if node.ExecutorKind == "human_gate" {
		manifest, err := verifiedStoredRebuildGate(checkpoint.Evidence, signer)
		if err != nil || manifest.Disposition != "released" || manifest.ReceiptDigest != result.ArtifactDigest {
			return checkpoint, ErrScholarRebuildConflict
		}
		if attempt.DaemonID == "scholar-rebuild-import" {
			if inherited.Origin.GateReceiptDigest != manifest.ReceiptDigest {
				return checkpoint, ErrScholarRebuildConflict
			}
		} else if attempt.DaemonID != "human-gate" || manifest.RunID != util.UUIDToString(node.RunID) ||
			manifest.NodeID != util.UUIDToString(node.ID) || manifest.AttemptID != util.UUIDToString(attempt.ID) ||
			manifest.Generation != node.Generation || manifest.ClaimEpoch+1 != node.ClaimEpoch ||
			manifest.PredecessorCommit != result.CanonicalCommit {
			return checkpoint, ErrScholarRebuildConflict
		}
		checkpoint.Origin.GateReceiptDigest = manifest.ReceiptDigest
	}
	return checkpoint, nil
}

func rebuildAbortedScholarGate(ctx context.Context, q *db.Queries, spec WorkflowGraphSpec,
	nodes map[string]db.WorkflowNode, gate db.WorkflowNode, previous db.WorkflowNodeResult,
	signer ed25519.PrivateKey) (db.WorkflowNode, []scholarCheckpointOrigin, error) {
	var empty db.WorkflowNode
	predecessorKey := publicationWorkflowSteps[gate.NodeKey].dependencies[0]
	if !sameUUID(nodes[predecessorKey].ID, previous.NodeID) {
		return empty, nil, ErrScholarRebuildConflict
	}
	var imports []scholarCheckpointImport
	origins := make([]scholarCheckpointOrigin, 0)
	for _, key := range scholarCheckpointPrefix(predecessorKey) {
		checkpoint, err := checkedScholarCheckpoint(ctx, q, nodes[key], signer)
		if err != nil {
			return empty, nil, fmt.Errorf("verify Publication origin checkpoint %s: %w", key, err)
		}
		imports = append(imports, checkpoint)
		origins = append(origins, checkpoint.Origin)
	}
	replacement, err := createWorkflowRunLocked(ctx, q, spec)
	if err != nil {
		return empty, nil, err
	}
	replacementNodes, err := q.ListWorkflowNodes(ctx, replacement.ID)
	if err != nil {
		return empty, nil, err
	}
	target := make(map[string]db.WorkflowNode, len(replacementNodes))
	for _, node := range replacementNodes {
		target[node.NodeKey] = node
	}
	for _, checkpoint := range imports {
		if err := importScholarCheckpoint(ctx, q, target[checkpoint.Origin.NodeKey], checkpoint); err != nil {
			return empty, nil, err
		}
	}
	for _, checkpoint := range imports {
		successors, err := q.ReleaseReadyWorkflowSuccessors(ctx, target[checkpoint.Origin.NodeKey].ID)
		if err != nil {
			return empty, nil, err
		}
		if err := resolveWorkflowSuccessorInputDigests(ctx, q, successors); err != nil {
			return empty, nil, err
		}
	}
	return target[gate.NodeKey], origins, nil
}

func importScholarCheckpoint(ctx context.Context, q *db.Queries, node db.WorkflowNode,
	checkpoint scholarCheckpointImport) error {
	manifest, err := json.Marshal(checkpoint)
	if err != nil {
		return err
	}
	attemptID := newWorkflowUUID()
	origin := checkpoint.Origin
	if _, err := q.CreateScholarRebuildImportAttempt(ctx, db.CreateScholarRebuildImportAttemptParams{
		ID: attemptID, NodeID: node.ID, CanonicalCommit: optionalText(origin.CanonicalCommit),
		ArtifactDigest: optionalText(origin.ArtifactDigest), Manifest: manifest,
	}); err != nil {
		return err
	}
	if _, err := q.CompleteImportedWorkflowNode(ctx, db.CompleteImportedWorkflowNodeParams{
		NodeID: node.ID, AttemptID: attemptID, ClaimEpoch: 1,
	}); err != nil {
		return err
	}
	_, err = q.CreateImportedWorkflowNodeResult(ctx, db.CreateImportedWorkflowNodeResultParams{
		NodeID: node.ID, AttemptID: attemptID, ClaimEpoch: 1, CanonicalCommit: origin.CanonicalCommit,
		ArtifactDigest: origin.ArtifactDigest, Manifest: manifest,
	})
	return err
}

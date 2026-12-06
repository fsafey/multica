package service

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5/pgtype"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

type publicationWorkflowStep struct {
	kind         string
	dependencies []string
	outputs      []string
	required     []string
}

// Keep the Publication v3 factory's per-node write boundaries at admission.
// Workspace admins can submit graphs directly, so later nodes cannot be
// allowed to rewrite a Scholar-reviewed artifact from an earlier step.
var publicationWorkflowSteps = map[string]publicationWorkflowStep{
	"lead-preparation": {
		kind: "agent", outputs: []string{"01-segmented.md", "issue-log.md", "quran-evidence-index.json", "quran-evidence/"},
		required: []string{"01-segmented.md", "issue-log.md"},
	},
	"terminology-02": {
		kind: "agent", dependencies: []string{"lead-preparation"},
		outputs: []string{"02-candidate-glossary.yaml", "02-glossary.md", "issue-log.md"},
	},
	"gate-02": {kind: "human_gate", dependencies: []string{"terminology-02"}},
	"translation-03-04": {
		kind: "agent", dependencies: []string{"gate-02"},
		outputs: []string{"03-t1-translation.md", "04-translator-self-review.md"},
	},
	"revision-05": {
		kind: "agent", dependencies: []string{"translation-03-04"},
		outputs: []string{"05-bilingual-revision.md", "issue-log.md"},
	},
	"gate-05": {kind: "human_gate", dependencies: []string{"revision-05"}},
	"lead-resolution-06": {
		kind: "agent", dependencies: []string{"gate-05"},
		outputs: []string{"06-review-resolution.md", "issue-log.md"},
	},
	"cultural-07": {
		kind: "agent", dependencies: []string{"lead-resolution-06"},
		outputs: []string{"07-cultural-review.md", "07-blocker-proposals.json"},
	},
	"sme-08": {
		kind: "agent", dependencies: []string{"lead-resolution-06"},
		outputs: []string{"08-sme-review.md", "08-blocker-proposals.json"},
	},
	"join-07-08": {
		kind: "deterministic", dependencies: []string{"cultural-07", "sme-08"},
		outputs: []string{"issue-log.md"},
	},
	"lead-09-review": {
		kind: "agent", dependencies: []string{"join-07-08"},
		outputs: []string{"09-publication-edit.md", "issue-log.md"}, required: []string{"09-publication-edit.md"},
	},
	"gate-10": {kind: "human_gate", dependencies: []string{"lead-09-review"}},
	"lead-10-finalize": {
		kind: "agent", dependencies: []string{"gate-10"},
		outputs: []string{"10-final.md"}, required: []string{"10-final.md"},
	},
}

func publicationGraphBook(spec WorkflowGraphSpec) (string, error) {
	var metadata struct {
		BookSlug string `json:"book_slug"`
	}
	if err := json.Unmarshal(spec.Metadata, &metadata); err != nil || !scholarGateSlug.MatchString(metadata.BookSlug) {
		return "", fmt.Errorf("Publication graph requires an exact book slug")
	}
	return metadata.BookSlug, nil
}

func validatePublicationGraph(spec WorkflowGraphSpec) error {
	book, err := publicationGraphBook(spec)
	if err != nil {
		return err
	}
	passageIssues := make(map[string]pgtype.UUID)
	issuePassages := make(map[pgtype.UUID]string)
	nodes := make(map[string]bool, len(spec.Nodes))
	for _, node := range spec.Nodes {
		passage := node.PassageKey
		step, known := publicationWorkflowSteps[node.NodeKey]
		if !known || !scholarGateSlug.MatchString(passage) || node.Key != passage+":"+node.NodeKey ||
			step.kind != node.ExecutorKind || !node.IssueID.Valid || sameUUID(node.IssueID, spec.AnchorIssueID) {
			return fmt.Errorf("invalid Publication v3 node %q", node.Key)
		}
		if existing, found := passageIssues[passage]; found && !sameUUID(existing, node.IssueID) {
			return fmt.Errorf("Publication passage %q has more than one issue", passage)
		}
		if existing, found := issuePassages[node.IssueID]; found && existing != passage {
			return fmt.Errorf("Publication passage issue is reused by %q and %q", existing, passage)
		}
		passageIssues[passage] = node.IssueID
		issuePassages[node.IssueID] = passage
		nodes[node.Key] = true

		if len(node.DependsOn) != len(step.dependencies) {
			return fmt.Errorf("Publication node %q lacks its required gate or checkpoint dependency", node.Key)
		}
		for _, dependency := range step.dependencies {
			if !slices.Contains(node.DependsOn, passage+":"+dependency) {
				return fmt.Errorf("Publication node %q must depend on %q", node.Key, dependency)
			}
		}
		if _, err := canonicalPublicationContract(node, book); err != nil {
			return err
		}
	}
	for passage := range passageIssues {
		for step := range publicationWorkflowSteps {
			if !nodes[passage+":"+step] {
				return fmt.Errorf("Publication passage %q is missing required node %q", passage, step)
			}
		}
	}
	return nil
}

type publicationNodeOutputContract struct {
	Operation      string   `json:"operation,omitempty"`
	Command        []string `json:"command,omitempty"`
	TimeoutSeconds int32    `json:"timeout_seconds,omitempty"`
	AllowedPaths   []string `json:"allowed_paths"`
	RequiredPaths  []string `json:"required_paths"`
	WriteSet       []string `json:"write_set,omitempty"`
}

func publicationNodeOutputPaths(node WorkflowNodeSpec, book string) (allowed, required []string) {
	step := publicationWorkflowSteps[node.NodeKey]
	prefix := "pipeline-output/" + node.PassageKey + "/"
	for _, name := range step.outputs {
		allowed = append(allowed, prefix+name)
	}
	if node.NodeKey == "lead-10-finalize" {
		allowed = append(allowed, "pipeline-output/_book-state-"+book+".md")
	}
	if len(step.required) == 0 {
		return allowed, allowed
	}
	for _, name := range step.required {
		required = append(required, prefix+name)
	}
	return allowed, required
}

func equalPublicationPaths(left, right []string) bool {
	a, b := slices.Clone(left), slices.Clone(right)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(a, b)
}

func canonicalPublicationContract(node WorkflowNodeSpec, book string) (json.RawMessage, error) {
	if node.ExecutorKind == "human_gate" {
		var contract scholarGateContract
		if err := strictPublicationContractJSON(node.OutputContract, &contract, "operation", "gate", "reviewed_path"); err != nil {
			return nil, err
		}
		return json.Marshal(contract)
	}
	var contract publicationNodeOutputContract
	keys := []string{"allowed_paths", "required_paths", "write_set"}
	if node.ExecutorKind == "deterministic" {
		keys = []string{"allowed_paths", "required_paths", "operation", "command", "timeout_seconds"}
	}
	if err := strictPublicationContractJSON(node.OutputContract, &contract, keys...); err != nil {
		return nil, fmt.Errorf("Publication node %q has an invalid output contract: %w", node.Key, err)
	}
	expected, required := publicationNodeOutputPaths(node, book)
	if !equalPublicationPaths(contract.AllowedPaths, expected) {
		return nil, fmt.Errorf("Publication node %q must use its exact factory write paths", node.Key)
	}
	if len(contract.WriteSet) != 0 && !equalPublicationPaths(contract.WriteSet, expected) {
		return nil, fmt.Errorf("Publication node %q declares a conflicting write_set", node.Key)
	}
	if len(contract.RequiredPaths) != 0 && !equalPublicationPaths(contract.RequiredPaths, required) {
		return nil, fmt.Errorf("Publication node %q must use its exact required outputs", node.Key)
	}
	if node.NodeKey == "join-07-08" && (contract.Operation != "repository_command_v1" ||
		!slices.Equal(contract.Command, []string{"uv", "run", "tools/workflow-issue-log-join.py", "--passage", node.PassageKey}) ||
		contract.TimeoutSeconds != 60) {
		return nil, fmt.Errorf("Publication join %q requires the canonical command and timeout", node.Key)
	}
	contract.AllowedPaths = expected
	contract.RequiredPaths = required
	contract.WriteSet = nil
	return json.Marshal(contract)
}

func validatePublicationIntegrationOutputs(run db.WorkflowRun, node db.WorkflowNode, commit string, verified []string) error {
	book, err := publicationGraphBook(WorkflowGraphSpec{Metadata: run.Metadata})
	if err != nil {
		return err
	}
	spec := WorkflowNodeSpec{PassageKey: node.PassageKey, NodeKey: node.NodeKey, ExecutorKind: node.ExecutorKind}
	_, required := publicationNodeOutputPaths(spec, book)
	if len(required) == 0 || !scholarGateCommit.MatchString(commit) || !equalPublicationPaths(verified, required) {
		return fmt.Errorf("Publication integration requires verified regular files in the exact canonical commit")
	}
	return nil
}

// PostgreSQL JSONB sorts object keys and collapses exact duplicates. Go's
// struct decoder also matches field names case-insensitively. Check the raw
// keys before using any typed value that will later be read back from JSONB.
func strictPublicationContractJSON(raw []byte, destination any, allowed ...string) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if first, err := decoder.Token(); err != nil || first != json.Delim('{') {
		return fmt.Errorf("output contract must be a JSON object")
	}
	seen := make(map[string]bool, len(allowed))
	for decoder.More() {
		token, err := decoder.Token()
		key, ok := token.(string)
		if err != nil || !ok || !slices.Contains(allowed, key) || seen[key] {
			return fmt.Errorf("invalid or duplicate output contract key %q", key)
		}
		seen[key] = true
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return err
		}
	}
	return strictScholarGateJSON(raw, destination)
}

package service

import (
	"bytes"
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5/pgtype"
)

type publicationWorkflowStep struct {
	kind         string
	dependencies []string
	requiredFile string
}

// These are the authority-bearing edges of the Publication v3 factory. A
// workspace admin can submit a graph directly, so factory checks alone do
// not protect an omitted gate, a bypass edge or a pre-gate final write.
var publicationWorkflowSteps = map[string]publicationWorkflowStep{
	"lead-preparation":   {"agent", nil, ""},
	"terminology-02":     {"agent", []string{"lead-preparation"}, "02-glossary.md"},
	"gate-02":            {"human_gate", []string{"terminology-02"}, ""},
	"translation-03-04":  {"agent", []string{"gate-02"}, ""},
	"revision-05":        {"agent", []string{"translation-03-04"}, "05-bilingual-revision.md"},
	"gate-05":            {"human_gate", []string{"revision-05"}, ""},
	"lead-resolution-06": {"agent", []string{"gate-05"}, ""},
	"cultural-07":        {"agent", []string{"lead-resolution-06"}, ""},
	"sme-08":             {"agent", []string{"lead-resolution-06"}, ""},
	"join-07-08":         {"deterministic", []string{"cultural-07", "sme-08"}, ""},
	"lead-09-review":     {"agent", []string{"join-07-08"}, "09-publication-edit.md"},
	"gate-10":            {"human_gate", []string{"lead-09-review"}, ""},
	"lead-10-finalize":   {"agent", []string{"gate-10"}, "10-final.md"},
}

func validatePublicationGraph(spec WorkflowGraphSpec) error {
	var metadata struct {
		BookSlug string `json:"book_slug"`
	}
	if err := json.Unmarshal(spec.Metadata, &metadata); err != nil || !scholarGateSlug.MatchString(metadata.BookSlug) {
		return fmt.Errorf("Publication graph requires an exact book slug")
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
		if step.kind != "human_gate" {
			if err := validatePublicationGraphOutputs(node, step, metadata.BookSlug); err != nil {
				return err
			}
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

func validatePublicationGraphOutputs(node WorkflowNodeSpec, step publicationWorkflowStep, book string) error {
	var contract struct {
		Operation      string   `json:"operation"`
		TimeoutSeconds int32    `json:"timeout_seconds"`
		WriteSet       []string `json:"write_set"`
		Command        []string `json:"command"`
		AllowedPaths   []string `json:"allowed_paths"`
		RequiredPaths  []string `json:"required_paths"`
	}
	keys := []string{"allowed_paths", "required_paths", "write_set"}
	if step.kind == "deterministic" {
		keys = []string{"allowed_paths", "operation", "command", "timeout_seconds"}
	}
	if err := strictPublicationContractJSON(node.OutputContract, &contract, keys...); err != nil {
		return fmt.Errorf("Publication node %q has an invalid output contract: %w", node.Key, err)
	}
	if len(contract.AllowedPaths) == 0 {
		return fmt.Errorf("Publication node %q requires bounded output paths", node.Key)
	}
	if len(contract.WriteSet) != 0 && !slices.Equal(contract.AllowedPaths, contract.WriteSet) {
		return fmt.Errorf("Publication node %q declares a conflicting write_set", node.Key)
	}
	for _, required := range contract.RequiredPaths {
		if !slices.Contains(contract.AllowedPaths, required) {
			return fmt.Errorf("Publication node %q requires output outside its allowed paths", node.Key)
		}
	}
	prefix := "pipeline-output/" + node.PassageKey + "/"
	finalPath := prefix + "10-final.md"
	if node.NodeKey == "join-07-08" && (!slices.Equal(contract.Command, []string{
		"uv", "run", "tools/workflow-issue-log-join.py", "--passage", node.PassageKey,
	}) || !slices.Equal(contract.AllowedPaths, []string{prefix + "issue-log.md"})) {
		return fmt.Errorf("Publication join %q requires the canonical command and output", node.Key)
	}
	for _, output := range contract.AllowedPaths {
		if node.NodeKey == "lead-10-finalize" {
			if output == finalPath || output == "pipeline-output/_book-state-"+book+".md" {
				continue
			}
		} else if output == prefix+"quran-evidence/" && node.NodeKey == "lead-preparation" {
			continue
		} else if strings.HasPrefix(output, prefix) && path.Dir(output)+"/" == prefix &&
			path.Clean(output) == output && strings.TrimSpace(output) == output && !strings.ContainsAny(output, "*?[\\") &&
			output != finalPath && !strings.HasSuffix(output, "/") {
			continue
		}
		return fmt.Errorf("Publication node %q cannot write %q", node.Key, output)
	}
	if step.requiredFile != "" {
		required := prefix + step.requiredFile
		if !slices.Contains(contract.AllowedPaths, required) ||
			(len(contract.RequiredPaths) != 0 && !slices.Contains(contract.RequiredPaths, required)) {
			return fmt.Errorf("Publication node %q must produce %q", node.Key, required)
		}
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

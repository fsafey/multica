package service

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

func TestPublicationWorkflowOutputContractKeepsAuthorityThroughJSONB(t *testing.T) {
	ctx := context.Background()
	pool := sharedTestPool(t)
	spec := publicationWorkflowTestSpec(t)
	for i := range spec.Nodes {
		raw, err := canonicalPublicationContract(spec.Nodes[i], "example-book")
		if err != nil {
			t.Fatal(err)
		}
		var roundtrip []byte
		if err := pool.QueryRow(ctx, "SELECT $1::jsonb", raw).Scan(&roundtrip); err != nil {
			t.Fatal(err)
		}
		spec.Nodes[i].OutputContract = roundtrip
	}
	if err := validateWorkflowGraph(spec); err != nil {
		t.Fatalf("valid Publication v3 graph refused after JSONB round-trip: %v", err)
	}

	// Go accepts Allowed_Paths as a case alias; JSONB puts it before
	// allowed_paths, changing which value would govern bundle writes.
	payload := json.RawMessage(`{
		"allowed_paths":["pipeline-output/passage/10-final.md"],
		"Allowed_Paths":["pipeline-output/passage/09-publication-edit.md"]
	}`)
	allowed := func(raw []byte) string {
		t.Helper()
		var contract struct {
			AllowedPaths []string `json:"allowed_paths"`
		}
		if err := json.Unmarshal(raw, &contract); err != nil {
			t.Fatal(err)
		}
		return strings.Join(contract.AllowedPaths, ",")
	}
	var roundtrip []byte
	if err := pool.QueryRow(ctx, "SELECT $1::jsonb", payload).Scan(&roundtrip); err != nil {
		t.Fatal(err)
	}
	if allowed(payload) == allowed(roundtrip) || !strings.Contains(allowed(roundtrip), "10-final.md") {
		t.Fatalf("fixture did not reproduce the JSONB case-alias switch: %s", roundtrip)
	}
	for i := range spec.Nodes {
		if spec.Nodes[i].NodeKey == "lead-09-review" {
			spec.Nodes[i].OutputContract = payload
			break
		}
	}
	if err := validateWorkflowGraph(spec); err == nil || !strings.Contains(err.Error(), "invalid or duplicate output contract key") {
		t.Fatalf("Publication graph admitted an output contract with a case alias: %v", err)
	}
}

func TestPublicationWorkflowRejectsAmbiguousExecutionFields(t *testing.T) {
	cases := map[string][]struct{ raw, want string }{
		"gate-10": {
			{`{"operation":"scholar_decision_gate_v1","gate":"gate-10","reviewed_path":"pipeline-output/passage/09-publication-edit.md","reviewed_path":"other.md"}`, scholarGateOperation},
		},
		"join-07-08": {
			{`{"operation":"repository_command_v1","command":["forbidden"],"Command":["uv","run","tools/workflow-issue-log-join.py","--passage","passage"],"allowed_paths":["pipeline-output/passage/issue-log.md"]}`, "invalid or duplicate output contract key"},
		},
		"lead-09-review": {
			{`{"allowed_paths":["pipeline-output/passage/09-publication-edit.md","pipeline-output/passage/issue-log.md"],"write_set":["pipeline-output/passage/10-final.md"]}`, "conflicting write_set"},
			{`{"allowed_paths":["pipeline-output/passage/09-publication-edit.md"],"Required_Paths":[]}`, "invalid or duplicate output contract key"},
		},
	}
	for name, cases := range cases {
		t.Run(name, func(t *testing.T) {
			for _, test := range cases {
				spec := publicationWorkflowTestSpec(t)
				for i := range spec.Nodes {
					if spec.Nodes[i].NodeKey == name {
						spec.Nodes[i].OutputContract = json.RawMessage(test.raw)
						break
					}
				}
				if err := validateWorkflowGraph(spec); err == nil || !strings.Contains(err.Error(), test.want) {
					t.Fatalf("validate output contract: %v, want %q", err, test.want)
				}
			}
		})
	}
}

func TestPublicationIntegrationRequiresExactOutputReport(t *testing.T) {
	run := db.WorkflowRun{Metadata: json.RawMessage(`{"book_slug":"example-book"}`)}
	node := db.WorkflowNode{PassageKey: "passage", NodeKey: "lead-10-finalize", ExecutorKind: "agent"}
	commit := strings.Repeat("a", 40)
	final := "pipeline-output/passage/10-final.md"
	if err := validatePublicationIntegrationOutputs(run, node, commit, []string{final}); err != nil {
		t.Fatal(err)
	}
	for _, paths := range [][]string{nil, {"pipeline-output/_book-state-example-book.md"}, {final, final}} {
		if err := validatePublicationIntegrationOutputs(run, node, commit, paths); err == nil {
			t.Fatalf("accepted incomplete or ambiguous output report: %v", paths)
		}
	}
}

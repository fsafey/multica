package daemon

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/multica-ai/multica/server/internal/workflowchecker"
)

func checkerTestGit(t *testing.T, repo string, args ...string) string {
	t.Helper()
	result, err := exec.Command("git", append([]string{"-C", repo}, args...)...).CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v: %s", args, err, result)
	}
	return strings.TrimSpace(string(result))
}

func checkerTestFile(t *testing.T, root, name, body string) {
	t.Helper()
	path := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
}

func checkerTestCommit(t *testing.T, repo string) string {
	t.Helper()
	checkerTestGit(t, repo, "add", "--all")
	checkerTestGit(t, repo, "-c", "user.name=Fixture", "-c", "user.email=checker@example.test", "commit", "-qm", "Fixture")
	return checkerTestGit(t, repo, "rev-parse", "HEAD")
}

func TestTrustedPublicationCheckerUsesImmutableCalibratedEvidence(t *testing.T) {
	publication := os.Getenv("MULTICA_CHECKER_TEST_PUBLICATION_ROOT")
	python := os.Getenv("MULTICA_CHECKER_TEST_PYTHON")
	if publication == "" || python == "" {
		t.Skip("set the offline Publication checker and Python fixture paths")
	}
	ruby, err := exec.LookPath("ruby")
	if err != nil {
		t.Fatal(err)
	}
	toolRepo, evidenceRepo := t.TempDir(), t.TempDir()
	checkerTestGit(t, toolRepo, "init", "-q")
	checkerTestGit(t, evidenceRepo, "init", "-q")
	for _, name := range checkerToolFiles {
		content, err := os.ReadFile(filepath.Join(publication, name))
		if err != nil {
			t.Fatal(err)
		}
		checkerTestFile(t, toolRepo, name, string(content))
	}
	release := checkerTestCommit(t, toolRepo)
	ctx := context.Background()
	toolDigest, err := writeCheckerSnapshot(ctx, toolRepo, release, filepath.Join(t.TempDir(), "pinned"), checkerToolFiles)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("MULTICA_SCHOLAR_CHECKER_RUBY", ruby)
	t.Setenv("MULTICA_SCHOLAR_CHECKER_PYTHON", python)
	t.Setenv("MULTICA_SCHOLAR_CHECKER_PYTHON_LIBRARY", os.Getenv("MULTICA_CHECKER_TEST_PYTHON_LIBRARY"))
	t.Setenv("MULTICA_SCHOLAR_CHECKER_RUNTIME_ROOTS", os.Getenv("MULTICA_CHECKER_TEST_RUNTIME_ROOTS"))
	t.Setenv("MULTICA_SCHOLAR_CHECKER_RUBY_LOAD_PATH", os.Getenv("MULTICA_CHECKER_TEST_RUBY_LOAD_PATH"))
	t.Setenv("MULTICA_SCHOLAR_CHECKER_SANDBOX", os.Getenv("MULTICA_CHECKER_TEST_SANDBOX"))
	dependencies, ready := configuredCheckerRuntime()
	if !ready {
		t.Fatal("test checker runtime dependency roots and sandbox are required")
	}
	runtimeDigest, err := dependencies.digest()
	if err != nil {
		t.Fatal(err)
	}
	bundleDigest := checkerBundleDigest(toolDigest, runtimeDigest)
	t.Setenv("MULTICA_SCHOLAR_CHECKER_REVISION", release)
	t.Setenv("MULTICA_SCHOLAR_CHECKER_BUNDLE_SHA256", bundleDigest)
	check := checkerRunner{controller: toolRepo, revision: release, bundleDigest: bundleDigest, runtime: dependencies}

	// Exercise the actual OS policy directly with an inert read and socket bind.
	checkerTestFile(t, evidenceRepo, "outside-snapshot.txt", "never read by the checker")
	probe := `
import pathlib, socket, sys
try:
    pathlib.Path(sys.argv[1]).read_bytes()
except OSError:
    pass
else:
    raise RuntimeError("producer worktree was readable")
with socket.socket() as sock:
    try:
        sock.bind(("127.0.0.1", 0))
    except PermissionError:
        pass
    else:
        raise RuntimeError("checker could bind a network socket")
`
	scratch := t.TempDir()
	project, err := filepath.EvalSymlinks(evidenceRepo)
	if err != nil {
		t.Fatal(err)
	}
	cmd, err := dependencies.command(ctx, python, scratch, scratch, scratch, project,
		"-I", "-S", "-c", probe, filepath.Join(project, "outside-snapshot.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("checker sandbox probe: %v: %s", err, output)
	}

	statePath := "pipeline-output/_book-state-chamran.md"
	selective := "---\ncalibration_k: 5\nevents:\n"
	for i := 1; i <= 5; i++ {
		selective += fmt.Sprintf("  approved-%d: {gate10_status: approved, gate10_sequence: %d}\n", i, i)
	}
	calibrating := selective + "  rejected: {gate10_status: rejected, gate10_sequence: 6, gate05_auto_promoted: true}\n---\n"
	selective += "---\n"
	checkerTestFile(t, evidenceRepo, statePath, selective)
	checkerTestFile(t, evidenceRepo, ".claude/translation/project.yaml",
		"paths: {lexicons: .claude/translation/lexicons, books: .claude/translation/books}\npassage_defaults: {output_root: pipeline-output}\n")
	checkerTestFile(t, evidenceRepo, ".claude/translation/lexicons/_index.yaml", "lexicons: []\n")
	checkerTestFile(t, evidenceRepo, ".claude/translation/passages/p-001.yaml", "book_slug: chamran\n")
	checkerTestFile(t, evidenceRepo, "pipeline-output/p-001/00-source.md", "العلم نور\n")
	checkerTestFile(t, evidenceRepo, "pipeline-output/p-001/02-glossary.md",
		"# Glossary\n\n| Arabic | Canonical English |\n|---|---|\n| العلم | knowledge |\n")
	checkerTestFile(t, evidenceRepo, "pipeline-output/_glossary-ledger-chamran.md",
		"## Book Glossary Ledger\n\n| Arabic Term | Canonical English | First Passage |\n|---|---|---|\n| العلم | knowledge | prior |\n")
	checkerTestFile(t, evidenceRepo, "pipeline-output/p-001/03-t1-translation.md", "Knowledge is light.\n")
	checkerTestFile(t, evidenceRepo, "pipeline-output/p-001/04-translator-self-review.md", "Self-review complete.\n")
	checkerTestFile(t, evidenceRepo, "pipeline-output/p-001/05-bilingual-revision.md",
		"## Revision Log\n\n| Location | Revision | Severity |\n|---|---|---|\n| 1 | wording | Minor |\n")
	issuePath := "pipeline-output/p-001/issue-log.md"
	issueHeader := "## Open Issues\n\n| ID | Issue | Status | Blocks Pass |\n|---|---|---|---|\n"
	checkerTestFile(t, evidenceRepo, issuePath, issueHeader+"| I1 | reviewed | resolved | none |\n")
	verified := checkerTestCommit(t, evidenceRepo)

	// The producer's committed checker and the controller's dirty checker must both be ignored.
	checkerTestFile(t, evidenceRepo, "tools/translation-gate-check.rb", "abort 'untrusted producer checker ran'\n")
	verified = checkerTestCommit(t, evidenceRepo)
	checkerTestFile(t, toolRepo, "tools/translation-gate-check.rb", "abort 'dirty controller checker ran'\n")

	approveState := func(body, commit string) {
		digest := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(body)))
		pins, err := json.Marshal(map[string]workflowchecker.TrustBaseline{"chamran": {
			Digest: digest, SourceCommit: commit, ApprovalRef: "fixture:verified-human-gate-history",
		}})
		if err != nil {
			t.Fatal(err)
		}
		t.Setenv("MULTICA_SCHOLAR_CHECKER_TRUST_BASELINES", string(pins))
	}
	approveState(selective, verified)
	for _, stage := range []string{"02", "05"} {
		observation, err := check.run(ctx, evidenceRepo, verified, t.TempDir(), "p-001", stage)
		if err != nil || observation.CheckerResult.Scope.Stage != stage {
			t.Fatalf("actual checker at %s: %+v %v", stage, observation, err)
		}
		if path := os.Getenv("MULTICA_CHECKER_TEST_OBSERVATION"); path != "" && stage == "05" {
			raw, err := json.Marshal(struct {
				Commit      string
				Observation workflowchecker.Observation
			}{verified, observation})
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, raw, 0600); err != nil {
				t.Fatal(err)
			}
		}
	}

	dependency := filepath.Join(dependencies.pythonLibrary, "tampered-fixture.py")
	if err := os.WriteFile(dependency, []byte("raise RuntimeError('tampered')"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := check.run(ctx, evidenceRepo, verified, t.TempDir(), "p-001", "05"); err == nil ||
		!strings.Contains(err.Error(), "do not match the release pin") {
		t.Fatalf("changed runtime dependency was not refused before execution: %v", err)
	}
	if err := os.Remove(dependency); err != nil {
		t.Fatal(err)
	}
	checkerTestFile(t, evidenceRepo, statePath, calibrating)
	reverted := checkerTestCommit(t, evidenceRepo)
	approveState(selective, reverted)
	if _, err := check.run(ctx, evidenceRepo, verified, t.TempDir(), "p-001", "05"); err == nil ||
		!strings.Contains(err.Error(), "does not have verified ancestry") {
		t.Fatalf("unrelated baseline ancestry was not refused: %v", err)
	}
	approveState(calibrating, reverted)
	if _, err := check.run(ctx, evidenceRepo, reverted, t.TempDir(), "p-001", "05"); err == nil {
		t.Fatal("a calibrated history with a later gate-10 rejection auto-promoted")
	}
	if _, err := check.run(ctx, evidenceRepo, verified, t.TempDir(), "p-001", "05"); err == nil {
		t.Fatal("untrusted historical calibration state auto-promoted")
	}

	checkerTestFile(t, evidenceRepo, statePath, selective)
	checkerTestFile(t, evidenceRepo, issuePath, issueHeader+"| I1 | blocked | open | 02 |\n")
	blocked := checkerTestCommit(t, evidenceRepo)
	approveState(selective, verified)
	if _, err := check.run(ctx, evidenceRepo, blocked, t.TempDir(), "p-001", "02"); err == nil {
		t.Fatal("the checker auto-promoted real blocking evidence")
	}
}

// Packaging can compute the exact release fingerprint without running any
// Publication checker or contacting Multica.
func TestPrintScholarCheckerBundlePin(t *testing.T) {
	if os.Getenv("MULTICA_CHECKER_PRINT_BUNDLE_PIN") != "1" {
		t.Skip("bundle pin calculation is a packaging operation")
	}
	dependencies, ready := configuredCheckerRuntime()
	if !ready {
		t.Fatal("configure the checker sandbox and runtime dependency roots")
	}
	digest, err := dependencies.digest()
	if err != nil {
		t.Fatal(err)
	}
	controller := os.Getenv("MULTICA_SCHOLAR_CHECKER_CONTROLLER")
	revision := os.Getenv("MULTICA_SCHOLAR_CHECKER_REVISION")
	if !filepath.IsAbs(controller) {
		t.Fatal("configure the exact checker controller checkout")
	}
	tools, err := writeCheckerSnapshot(context.Background(), controller, revision, filepath.Join(t.TempDir(), "tools"), checkerToolFiles)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("MULTICA_SCHOLAR_CHECKER_BUNDLE_SHA256=%s", checkerBundleDigest(tools, digest))
}

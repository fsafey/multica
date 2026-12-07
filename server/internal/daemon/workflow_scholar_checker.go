package daemon

import (
	"bufio"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/multica-ai/multica/server/internal/workflowchecker"
)

const checkerMaxSnapshotBytes = 512 << 20

type checkerRunner struct {
	controller   string
	revision     string
	bundleDigest string
	runtime      checkerRuntime
}

func configuredCheckerRunner() (checkerRunner, bool) {
	runtime, ready := configuredCheckerRuntime()
	config := checkerRunner{
		controller:   os.Getenv("MULTICA_SCHOLAR_CHECKER_CONTROLLER"),
		revision:     os.Getenv("MULTICA_SCHOLAR_CHECKER_REVISION"),
		bundleDigest: os.Getenv("MULTICA_SCHOLAR_CHECKER_BUNDLE_SHA256"),
		runtime:      runtime,
	}
	return config, ready && filepath.IsAbs(config.controller) &&
		workflowchecker.Commit.MatchString(config.revision) && workflowchecker.Digest.MatchString(config.bundleDigest)
}

func checkerGit(ctx context.Context, repository string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", repository}, args...)...)
	cmd.Env = []string{"PATH=/usr/bin:/bin:/usr/local/bin:/opt/homebrew/bin", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_NO_REPLACE_OBJECTS=1", "GIT_NO_LAZY_FETCH=1", "GIT_TERMINAL_PROMPT=0"}
	return cmd
}

// Read regular blobs directly from the selected tree. Worktree hooks,
// .gitattributes export filters, symlinks and local dirty files have no role.
func writeCheckerSnapshot(ctx context.Context, repo, revision, destination string, paths []string) (string, error) {
	if !workflowchecker.Commit.MatchString(revision) {
		return "", errors.New("checker snapshot requires a full Git commit")
	}
	kind, err := checkerGit(ctx, repo, "cat-file", "-t", revision).Output()
	if err != nil || string(kind) != "commit\n" {
		return "", errors.New("checker snapshot revision is not a commit")
	}
	list, err := checkerGit(ctx, repo, append([]string{"ls-tree", "-r", "-z", "--full-tree", revision, "--"}, paths...)...).Output()
	if err != nil || len(list) == 0 {
		return "", errors.New("checker snapshot has no readable inputs")
	}
	if err := os.Mkdir(destination, 0700); err != nil {
		return "", err
	}
	hash := sha256.New()
	cmd := checkerGit(ctx, repo, "cat-file", "--batch")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return "", err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", err
	}
	if err := cmd.Start(); err != nil {
		return "", err
	}
	defer func() {
		_ = stdin.Close()
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	reader := bufio.NewReader(stdout)
	var total int64
	for _, entry := range strings.Split(strings.TrimSuffix(string(list), "\x00"), "\x00") {
		metadata, name, ok := strings.Cut(entry, "\t")
		fields := strings.Fields(metadata)
		if !ok || len(fields) != 3 || fields[1] != "blob" ||
			(fields[0] != "100644" && fields[0] != "100755") ||
			!filepath.IsLocal(name) || filepath.ToSlash(filepath.Clean(name)) != name || strings.ContainsAny(name, "\\\r\n") {
			return "", errors.New("checker snapshot contains a non-regular input")
		}
		if _, err := fmt.Fprintln(stdin, fields[2]); err != nil {
			return "", err
		}
		line, err := reader.ReadString('\n')
		response := strings.Fields(line)
		if err != nil || len(response) != 3 || response[0] != fields[2] || response[1] != "blob" {
			return "", errors.New("checker snapshot blob read failed")
		}
		size, err := strconv.ParseInt(response[2], 10, 64)
		if err != nil || size < 0 || size > checkerMaxSnapshotBytes-total {
			return "", errors.New("checker snapshot exceeds size bound")
		}
		total += size
		path := filepath.Join(destination, name)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			return "", err
		}
		file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0400)
		if err != nil {
			return "", err
		}
		fmt.Fprintf(hash, "%s\x00%d\x00", name, size)
		_, writeErr := io.CopyN(io.MultiWriter(file, hash), reader, size)
		closeErr := file.Close()
		end, endErr := reader.ReadByte()
		if writeErr != nil || closeErr != nil || endErr != nil || end != '\n' {
			return "", errors.New("checker snapshot copy failed")
		}
	}
	_ = stdin.Close()
	if err := cmd.Wait(); err != nil {
		return "", err
	}
	return fmt.Sprintf("sha256:%x", hash.Sum(nil)), nil
}

func checkerSnapshotMode(root string, mode os.FileMode) error {
	return filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return os.Chmod(path, mode)
		}
		return nil
	})
}

var checkerToolFiles = []string{
	"tools/translation-gate-check.rb", "tools/shared_lock.rb", "tools/glossary_rows.rb",
	"tools/term-resolve.py", "tools/scoped_rulings.py",
}

func checkerSignals(stdout string) (string, map[string]string, error) {
	var raw string
	for _, line := range strings.Split(stdout, "\n") {
		if strings.HasPrefix(line, "SIGNALS ") {
			if raw != "" || len(line) > 8192 {
				return "", nil, errors.New("checker must emit one bounded signals line")
			}
			raw = line
		}
	}
	if raw == "" {
		return "", nil, errors.New("checker did not emit signals")
	}
	signals := make(map[string]string)
	for _, field := range strings.Fields(strings.TrimPrefix(raw, "SIGNALS ")) {
		key, value, ok := strings.Cut(field, "=")
		if _, repeated := signals[key]; !ok || key == "" || repeated {
			return "", nil, errors.New("checker signals contain an invalid or repeated key")
		}
		signals[key] = value
	}
	return raw, signals, nil
}

func (c checkerRunner) run(ctx context.Context, repository, commit, scratch, passage, stage string) (workflowchecker.Observation, error) {
	var observation workflowchecker.Observation
	if !workflowchecker.Slug.MatchString(passage) || (stage != "02" && stage != "05") {
		return observation, errors.New("checker only accepts an exact early gate")
	}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	tools, evidence := filepath.Join(scratch, "checker-tools"), filepath.Join(scratch, "checker-evidence")
	toolDigest, err := writeCheckerSnapshot(ctx, c.controller, c.revision, tools, checkerToolFiles)
	if err != nil {
		return observation, err
	}
	runtimeDigest, err := c.runtime.digest()
	if err != nil {
		return observation, err
	}
	digest := checkerBundleDigest(toolDigest, runtimeDigest)
	if digest != c.bundleDigest {
		return observation, errors.New("checker tool and runtime bundle do not match the release pin")
	}
	_, err = writeCheckerSnapshot(ctx, repository, commit, evidence, []string{
		".claude/translation", "pipeline-output", "sources",
	})
	if err != nil {
		return observation, err
	}
	if err := checkerSnapshotMode(evidence, 0500); err != nil {
		return observation, err
	}
	defer checkerSnapshotMode(evidence, 0700)
	ruby, err := filepath.EvalSymlinks(c.runtime.ruby)
	if err != nil {
		return observation, err
	}
	project, err := filepath.EvalSymlinks(repository)
	if err != nil {
		return observation, err
	}
	for _, root := range c.runtime.roots {
		if withinCheckerRoots(root, []string{project}) || withinCheckerRoots(project, []string{root}) {
			return observation, errors.New("checker runtime overlaps the producer repository")
		}
	}
	boot := "$LOAD_PATH.replace(ARGV.shift.split(File::PATH_SEPARATOR)); load(ARGV.shift)"
	cmd, err := c.runtime.command(ctx, ruby, tools, evidence, scratch, project,
		"--disable-gems", "-e", boot, "--", strings.Join(c.runtime.rubyLoadPath, string(os.PathListSeparator)),
		filepath.Join(tools, "tools", "translation-gate-check.rb"), "--passage", passage, "--gate", stage)
	if err != nil {
		return observation, err
	}
	stdout, err := cmd.Output()
	if err != nil {
		return observation, errors.New("independent checker did not pass")
	}
	raw, signals, err := checkerSignals(string(stdout))
	if err != nil {
		return observation, err
	}
	book := signals["book"]
	if !workflowchecker.Slug.MatchString(book) || signals["passage"] != passage || signals["gate"] != stage {
		return observation, errors.New("checker result does not identify this exact passage and stage")
	}
	statePath := "pipeline-output/_book-state-" + book + ".md"
	if signals["state_file"] != statePath {
		return observation, errors.New("checker did not read the canonical calibration file")
	}
	state, err := os.ReadFile(filepath.Join(evidence, filepath.FromSlash(statePath)))
	if err != nil {
		return observation, errors.New("checker calibration state unavailable")
	}
	observation = workflowchecker.Observation{
		CheckerRevision: c.revision, CheckerBundleSHA256: digest,
		CheckerSignalsSHA256: fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(raw))),
		TrustStateSHA256:     fmt.Sprintf("sha256:%x", sha256.Sum256(state)),
		CheckerResult: workflowchecker.Result{
			ExitCode: 0, GateCheck: signals["gate_check"], Action: signals["gate_"+stage+"_action"],
			BookPhase: signals["book_phase"], Scope: workflowchecker.Scope{BookSlug: book, PassageKey: passage, Stage: stage},
		},
	}
	if !observation.Eligible(observation.CheckerResult.Scope) {
		return workflowchecker.Observation{}, errors.New("independent checker kept this checkpoint in human review")
	}
	baseline, ok := workflowchecker.TrustedBaseline(book, observation.TrustStateSHA256)
	if !ok || checkerGit(ctx, repository, "merge-base", "--is-ancestor", baseline.SourceCommit, commit).Run() != nil {
		return workflowchecker.Observation{}, errors.New("checker baseline does not have verified ancestry")
	}
	baselineState, err := checkerGit(ctx, repository, "show", baseline.SourceCommit+":"+statePath).Output()
	if err != nil || sha256.Sum256(baselineState) != sha256.Sum256(state) {
		return workflowchecker.Observation{}, errors.New("checker baseline provenance does not match the calibration bytes")
	}
	return observation, nil
}

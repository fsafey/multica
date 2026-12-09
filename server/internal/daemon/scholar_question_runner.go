package daemon

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/pkg/protocol"
)

const (
	scholarQuestionProject   = "06666d70-f023-48cc-80ad-c5ac35ececb2"
	scholarQuestionWorkspace = "b1de3750-4ff8-44fe-87cb-f1444b37a74f"
	scholarQuestionLead      = "72009bfa-056c-4817-8db4-114763f7a959"
	scholarQuestionSandbox   = "/usr/bin/sandbox-exec"
	scholarQuestionGit       = "/usr/bin/git"
	scholarQuestionMaxFile   = 24 * 1024
	scholarQuestionMaxPrompt = 96 * 1024
	scholarQuestionTimeout   = 4 * time.Minute
)

var (
	scholarQuestionSHA         = regexp.MustCompile(`^[a-f0-9]{40}$`)
	scholarQuestionSHA256      = regexp.MustCompile(`^[a-f0-9]{64}$`)
	scholarQuestionSlug        = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)
	scholarQuestionModel       = regexp.MustCompile(`^claude-[a-z0-9]+([.-][a-z0-9]+)*$`)
	errScholarQuestionInactive = errors.New("Scholar question task is no longer active")
)

// The daemon runs broker code from the reviewed release pin, never from the
// predecessor that supplied evidence. Only the broker can read its task token
// and Scholar credentials. The model process has its own empty sandbox.
var scholarQuestionBrokerFiles = []string{
	"harness.py", "question_jobs.py", "graph_checker.py", "graph_rebuild_jobs.py",
	"multica_comment.py", "occurrence_alignment.py", "procedure_issue_log.py", "scoped_rulings.py", "ruling_jobs.py",
}

type scholarQuestionRunner struct {
	repo, adapterRevision, uvPath, cacheDir, pythonDir string
	provider, providerDigest, providerURL, providerKey string
	scholarURL, producerKey, signingKey                string
}

type scholarQuestionLocator struct {
	Transport     string `json:"transport"`
	QuestionID    string `json:"question_id"`
	ApplicationID string `json:"application_id"`
	IssueID       string `json:"issue_id"`
	TaskID        string `json:"task_id"`
	WorkspaceID   string `json:"workspace_id"`
}

type scholarQuestionCitation struct {
	Label string `json:"label"`
	Path  string `json:"path"`
	SHA   string `json:"sha"`
}

type scholarQuestionReview struct {
	scholarQuestionLocator
	AgentID string                    `json:"agent_id"`
	Book    string                    `json:"book_slug"`
	Passage string                    `json:"passage_slug"`
	Stage   string                    `json:"stage"`
	Text    string                    `json:"text"`
	Quotes  []scholarQuestionCitation `json:"citations"`
}

type scholarQuestionAnswer struct {
	Text      string `json:"text"`
	Citations []int  `json:"citation_indices"`
}

type scholarLimitedBuffer struct {
	buffer bytes.Buffer
	limit  int
}

func (b *scholarLimitedBuffer) Write(p []byte) (int, error) {
	if len(p) > b.limit-b.buffer.Len() {
		return 0, errors.New("Scholar question subprocess exceeded its output limit")
	}
	return b.buffer.Write(p)
}

func scholarQuestionExec(cmd *exec.Cmd, maxBytes int) ([]byte, error) {
	var output scholarLimitedBuffer
	output.limit = maxBytes
	cmd.Stdout = &output
	cmd.Stderr = io.Discard
	if err := cmd.Run(); err != nil {
		return nil, err
	}
	return output.buffer.Bytes(), nil
}

// scholarQuestionProviderKeyEnv, scholarQuestionProducerKeyEnv, and
// scholarQuestionSigningKeyEnv carry credentials for the Scholar question
// runner only. They live in the MULTICA_ namespace on purpose: mergeEnv drops
// every inherited MULTICA_* variable from agent task environments, so the
// runner's production secrets never reach an agent task. brokerCommand hands
// the harness keys to its own harness.py subprocess under the plain HARNESS_*
// names.
const (
	scholarQuestionProviderKeyEnv = "MULTICA_SCHOLAR_QUESTION_ANTHROPIC_API_KEY"
	scholarQuestionProducerKeyEnv = "MULTICA_SCHOLAR_QUESTION_HARNESS_PRODUCER_API_KEY"
	scholarQuestionSigningKeyEnv  = "MULTICA_SCHOLAR_QUESTION_HARNESS_INGEST_SIGNING_KEY"
)

// scholarQuestionProviderKey prefers the runner-only variable. The
// ANTHROPIC_API_KEY fallback keeps a daemon started by an older launcher
// working, but that key is also inherited by agent tasks: launchers should
// export scholarQuestionProviderKeyEnv instead.
func scholarQuestionProviderKey() string {
	if key := os.Getenv(scholarQuestionProviderKeyEnv); key != "" {
		return key
	}
	return os.Getenv("ANTHROPIC_API_KEY")
}

func configureScholarQuestionRunner(cfg Config, logger *slog.Logger) *scholarQuestionRunner {
	repo := os.Getenv("MULTICA_SCHOLAR_QUESTION_REPOSITORY")
	pin := os.Getenv("MULTICA_SCHOLAR_QUESTION_ADAPTER_REVISION")
	digest := os.Getenv("MULTICA_SCHOLAR_QUESTION_CLAUDE_SHA256")
	if repo == "" && pin == "" && digest == "" {
		return nil
	}
	runner, err := newScholarQuestionRunner(cfg, repo, pin, digest)
	if err != nil {
		logger.Warn("Scholar question capability is disabled", "reason", err.Error())
		return nil
	}
	return runner
}

func newScholarQuestionRunner(cfg Config, repo, pin, digest string) (*scholarQuestionRunner, error) {
	if runtime.GOOS != "darwin" || !filepath.IsAbs(repo) ||
		!scholarQuestionSHA.MatchString(pin) || !scholarQuestionSHA256.MatchString(digest) {
		return nil, errors.New("requires macOS, an absolute evidence repository, and full adapter and Claude executable pins")
	}
	repo, err := filepath.EvalSymlinks(repo)
	if err != nil {
		return nil, errors.New("evidence repository is unavailable")
	}
	cli := cfg.Agents["claude"].Path
	if !filepath.IsAbs(cli) {
		return nil, errors.New("configured Claude native CLI is unavailable")
	}
	cli, err = filepath.EvalSymlinks(cli)
	if err != nil {
		return nil, errors.New("configured Claude native CLI is unavailable")
	}
	uvPath, err := exec.LookPath("uv")
	if err != nil || !filepath.IsAbs(uvPath) {
		return nil, errors.New("Publication adapter requires uv")
	}
	key, producer, signing := scholarQuestionProviderKey(), os.Getenv(scholarQuestionProducerKeyEnv), os.Getenv(scholarQuestionSigningKeyEnv)
	if key == "" || producer == "" || signing == "" {
		return nil, errors.New("requires existing Claude API and Scholar producer credentials")
	}
	providerURL := envOrDefault("ANTHROPIC_BASE_URL", "https://api.anthropic.com")
	scholarURL := envOrDefault("HARNESS_API_URL", "https://api.imam-us.org")
	for _, raw := range []string{cfg.ServerBaseURL, providerURL, scholarURL} {
		if _, err := scholarQuestionURL(raw); err != nil {
			return nil, errors.New("one of the configured service origins is invalid")
		}
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return nil, errors.New("daemon cache directory is unavailable")
	}
	runner := &scholarQuestionRunner{
		repo: repo, adapterRevision: pin, uvPath: uvPath,
		cacheDir:  envOrDefault("UV_CACHE_DIR", filepath.Join(home, ".cache", "uv")),
		pythonDir: envOrDefault("UV_PYTHON_INSTALL_DIR", filepath.Join(home, ".local", "share", "uv", "python")),
		provider:  cli, providerDigest: digest, providerURL: providerURL, providerKey: key,
		scholarURL: scholarURL, producerKey: producer, signingKey: signing,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if _, err := os.Stat(scholarQuestionSandbox); err != nil || !runner.hasQualifiedExecutable() {
		return nil, errors.New("Claude binary or macOS sandbox could not be verified")
	}
	for _, file := range scholarQuestionBrokerFiles {
		if _, err := runner.readBlob(ctx, pin, "tools/"+file, 512*1024); err != nil {
			return nil, errors.New("release-pinned Publication question adapter is unavailable")
		}
	}
	return runner, nil
}

func scholarQuestionURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Path != "" && u.Path != "/") || (u.Scheme != "https" &&
		!(u.Scheme == "http" && (u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback()))) {
		return nil, errors.New("expected a TLS service origin or a loopback fixture")
	}
	return u, nil
}

func (r *scholarQuestionRunner) hasQualifiedExecutable() bool {
	file, err := os.Open(r.provider)
	if err != nil {
		return false
	}
	defer file.Close()
	stat, err := file.Stat()
	if err != nil || !stat.Mode().IsRegular() || stat.Mode().Perm()&0111 == 0 {
		return false
	}
	// Seatbelt starts only the pinned native provider, never a shell wrapper.
	var magic [4]byte
	if _, err := io.ReadFull(file, magic[:]); err != nil {
		return false
	}
	switch hex.EncodeToString(magic[:]) {
	case "cffaedfe", "feedfacf", "cafebabe", "cafebabf":
	default:
		return false
	}
	h := sha256.New()
	h.Write(magic[:])
	_, err = io.Copy(h, file)
	return err == nil && hex.EncodeToString(h.Sum(nil)) == r.providerDigest
}

func (r *scholarQuestionRunner) readBlob(ctx context.Context, revision, rel string, limit int) ([]byte, error) {
	if !scholarQuestionSHA.MatchString(revision) || rel == "" || path.Clean(rel) != rel ||
		strings.HasPrefix(rel, "/") || rel == ".." || strings.HasPrefix(rel, "../") ||
		strings.ContainsAny(rel, "\\:\x00\r\n\t") {
		return nil, errors.New("invalid evidence pin")
	}
	git := func(args ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, scholarQuestionGit, append([]string{"-C", r.repo, "--literal-pathspecs"}, args...)...)
		cmd.Env = []string{"PATH=/usr/bin:/bin", "GIT_NO_REPLACE_OBJECTS=1", "GIT_NO_LAZY_FETCH=1", "GIT_OPTIONAL_LOCKS=0", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null"}
		return cmd
	}
	entry, err := scholarQuestionExec(git("ls-tree", "-z", revision, "--", rel), 2048)
	if err != nil {
		return nil, err
	}
	metadata, name, ok := bytes.Cut(bytes.TrimSuffix(entry, []byte{0}), []byte{'\t'})
	fields := strings.Fields(string(metadata))
	if !ok || string(name) != rel || len(fields) != 3 || fields[1] != "blob" ||
		(fields[0] != "100644" && fields[0] != "100755") {
		return nil, errors.New("pinned evidence is not a regular file")
	}
	return scholarQuestionExec(git("cat-file", "blob", fields[2]), limit)
}

func (r *scholarQuestionRunner) brokerCommand(ctx context.Context, dir, server string, task Task, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, r.uvPath, append([]string{
		"run", "--no-project", "--offline", filepath.Join(dir, "harness.py"), "question",
	}, args...)...)
	cmd.Dir = dir
	cmd.Env = []string{
		"PATH=/usr/bin:/bin", "HOME=" + dir, "TMPDIR=" + dir,
		"UV_CACHE_DIR=" + r.cacheDir, "UV_PYTHON_INSTALL_DIR=" + r.pythonDir,
		"MULTICA_SERVER_URL=" + server, "MULTICA_TOKEN=" + task.AuthToken,
		"MULTICA_TASK_ID=" + task.ID, "MULTICA_AGENT_ID=" + task.AgentID,
		"MULTICA_SCHOLAR_GRAPH_QUESTION=" + string(task.ScholarGraphQuestion),
		"HARNESS_API_URL=" + r.scholarURL, "HARNESS_PRODUCER_API_KEY=" + r.producerKey,
		"HARNESS_INGEST_SIGNING_KEY=" + r.signingKey,
	}
	return cmd
}

func canonicalQuestionID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && id.String() == value
}

func decodeScholarQuestionClaim(task Task) (scholarQuestionLocator, error) {
	var loc scholarQuestionLocator
	if err := json.Unmarshal(task.ScholarGraphQuestion, &loc); err != nil ||
		loc.Transport != "graph" || loc.WorkspaceID != scholarQuestionWorkspace ||
		loc.TaskID != task.ID || loc.ApplicationID != task.ID || loc.IssueID != task.IssueID ||
		task.WorkspaceID != loc.WorkspaceID || task.ProjectID != scholarQuestionProject || task.AgentID != scholarQuestionLead ||
		!task.StartClaimSupported || task.Workflow != nil || task.Integration != nil ||
		task.TriggerCommentID != "" || !strings.HasPrefix(task.AuthToken, "mat_") ||
		!scholarQuestionSHA.MatchString(task.ScholarQuestionEvidenceCommit) ||
		!scholarQuestionModel.MatchString(task.ScholarQuestionModel) {
		return loc, errors.New("invalid Scholar question task claim")
	}
	for _, field := range []string{loc.QuestionID, loc.TaskID, loc.IssueID, task.RuntimeID} {
		if !canonicalQuestionID(field) {
			return loc, errors.New("invalid Scholar question task locator")
		}
	}
	return loc, nil
}

func (r *scholarQuestionRunner) makePrompt(ctx context.Context, task Task, review scholarQuestionReview) ([]byte, map[int]bool, error) {
	files := map[string]string{"02": "02-glossary.md", "05": "05-bilingual-revision.md", "10": "09-publication-edit.md"}
	reviewed := "pipeline-output/" + review.Passage + "/" + files[review.Stage]
	if !scholarQuestionSlug.MatchString(review.Book) || !scholarQuestionSlug.MatchString(review.Passage) ||
		files[review.Stage] == "" || task.ScholarQuestionReviewedPath != reviewed ||
		strings.TrimSpace(review.Text) == "" || len(review.Text) > 8192 ||
		len(review.Quotes) < 1 || len(review.Quotes) > 12 {
		return nil, nil, errors.New("invalid Scholar review evidence")
	}
	type evidence struct {
		Index   int    `json:"index"`
		Label   string `json:"label"`
		Path    string `json:"path"`
		SHA     string `json:"commit"`
		Body    string `json:"reviewed_text"`
		Excerpt bool   `json:"excerpt,omitempty"`
	}
	prompt := struct {
		Question string     `json:"scholar_question"`
		Evidence []evidence `json:"pinned_evidence"`
	}{Question: review.Text}
	shared := make(map[int]bool)
	seenReview := false
	budget := scholarQuestionMaxPrompt
	// The actual reviewed file gets the first allocation even when it occurs
	// later in the proposal's citation list.
	for _, primary := range []bool{true, false} {
		for i, citation := range review.Quotes {
			if primary != (citation.Path == reviewed) {
				continue
			}
			if primary && (seenReview || citation.SHA != task.ScholarQuestionEvidenceCommit) {
				return nil, nil, errors.New("reviewed citation differs from the signed predecessor")
			}
			if !primary && !strings.HasPrefix(citation.Path, "pipeline-output/"+review.Passage+"/") &&
				!strings.HasPrefix(citation.Path, ".claude/translation/") {
				continue
			}
			body, err := r.readBlob(ctx, citation.SHA, citation.Path, 2*1024*1024)
			if err != nil || !utf8.Valid(body) || budget < 1024 {
				if primary {
					return nil, nil, errors.New("pinned reviewed file is absent, non-text, or exceeds the evidence bound")
				}
				continue
			}
			limit := min(scholarQuestionMaxFile, budget)
			excerpt := len(body) > limit
			if excerpt {
				for !utf8.RuneStart(body[limit]) {
					limit--
				}
				body = body[:limit]
			}
			seenReview = seenReview || primary
			budget -= len(body)
			shared[i] = true
			prompt.Evidence = append(prompt.Evidence, evidence{i, citation.Label, citation.Path, citation.SHA, string(body), excerpt})
		}
	}
	if !seenReview {
		return nil, nil, errors.New("missing signed reviewed citation")
	}
	rendered, err := json.Marshal(prompt)
	return rendered, shared, err
}

func (r *scholarQuestionRunner) prepareBroker(ctx context.Context, dir string) error {
	for _, file := range scholarQuestionBrokerFiles {
		source, err := r.readBlob(ctx, r.adapterRevision, "tools/"+file, 512*1024)
		if err != nil {
			return errors.New("release-pinned Publication question adapter is unavailable")
		}
		if err := os.WriteFile(filepath.Join(dir, file), source, 0600); err != nil {
			return errors.New("cannot prepare the private Publication adapter")
		}
	}
	return nil
}

func (r *scholarQuestionRunner) answer(ctx context.Context, server string, task Task, loc scholarQuestionLocator, brokerDir, modelDir string) error {
	get := r.brokerCommand(ctx, brokerDir, server, task, "context", "--id", loc.QuestionID, "--application", loc.ApplicationID)
	raw, err := scholarQuestionExec(get, 96*1024)
	if err != nil {
		return errors.New("Scholar question context is unavailable")
	}
	var review scholarQuestionReview
	if json.Unmarshal(raw, &review) != nil || review.Transport != loc.Transport ||
		review.QuestionID != loc.QuestionID || review.ApplicationID != loc.ApplicationID ||
		review.IssueID != loc.IssueID || review.TaskID != loc.TaskID || review.AgentID != task.AgentID {
		return errors.New("Scholar context does not match the claimed question")
	}
	prompt, shared, err := r.makePrompt(ctx, task, review)
	if err != nil {
		return err
	}
	decision, err := r.generate(ctx, modelDir, task.ScholarQuestionModel, prompt)
	if err != nil {
		return err
	}
	decision.Text = strings.TrimSpace(decision.Text)
	if size := utf8.RuneCountInString(decision.Text); size < 1 || size > 4000 || len(decision.Citations) > len(shared) {
		return errors.New("informational answer exceeds its limits")
	}
	indices := slices.Clone(decision.Citations)
	slices.Sort(indices)
	if len(slices.Compact(slices.Clone(indices))) != len(indices) {
		return errors.New("informational answer reused a citation index")
	}
	contextFile := filepath.Join(brokerDir, "question-context.json")
	if err := os.WriteFile(contextFile, raw, 0600); err != nil {
		return errors.New("cannot preserve the private question context for the answer")
	}
	args := []string{"answer", "--context", contextFile, "--answer-file", "-", "--request-id", loc.ApplicationID}
	for _, index := range indices {
		if !shared[index] {
			return errors.New("informational answer cites evidence it was not given")
		}
		args = append(args, "--citation-index", strconv.Itoa(index))
	}
	post := r.brokerCommand(ctx, brokerDir, server, task, args...)
	post.Stdin = strings.NewReader(decision.Text)
	reply, err := scholarQuestionExec(post, 96*1024)
	if err != nil {
		return errors.New("Scholar did not confirm the answer")
	}
	prefix := "HARNESS question=" + loc.QuestionID + " answer="
	line := strings.TrimSuffix(string(reply), "\n")
	if !strings.HasPrefix(line, prefix) || !canonicalQuestionID(strings.TrimPrefix(line, prefix)) {
		return errors.New("Scholar answer receipt differs from the claimed question")
	}
	return nil
}

func privateQuestionDir() (string, error) {
	dir, err := os.MkdirTemp("", "multica-scholar-question-")
	if err != nil {
		return "", err
	}
	canonical, err := filepath.EvalSymlinks(dir)
	if err != nil {
		_ = os.Remove(dir)
		return "", err
	}
	return canonical, nil
}

func (d *Daemon) runScholarQuestion(ctx context.Context, task Task) {
	report := terminalTaskReport{kind: terminalTaskReportFail, taskID: task.ID, failureReason: "agent_error"}
	var failure error
	if d.scholarQuestion == nil {
		failure = errors.New("qualified Scholar question runner is unavailable")
	} else {
		failure = d.executeScholarQuestion(ctx, task)
	}
	if errors.Is(failure, errStartClaimRejected) || errors.Is(failure, errScholarQuestionInactive) {
		// This delivery no longer owns terminal state. A task-ID-only callback
		// could race a newer owner or overwrite the reason the server stopped it.
		return
	}
	if failure == nil {
		report.kind = terminalTaskReportComplete
	} else if d.logger != nil {
		d.logger.Warn("Scholar question stopped", "task_id", task.ID, "reason", failure.Error())
		report.errorMessage = "Scholar question delivery failed"
		if d.scholarQuestion == nil {
			report.errorMessage = failure.Error()
		}
	}
	terminalCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
	defer cancel()
	if err := d.reportTerminalTask(terminalCtx, report); err != nil {
		d.logger.Warn("Scholar question terminal receipt unavailable", "task_id", task.ID)
	}
}

func (d *Daemon) executeScholarQuestion(ctx context.Context, task Task) error {
	loc, err := decodeScholarQuestionClaim(task)
	if err != nil {
		return err
	}
	d.mu.Lock()
	rt, ok := d.runtimeIndex[task.RuntimeID]
	d.mu.Unlock()
	if !ok || rt.Provider != "claude" || rt.ProfileID != "" {
		return errors.New("Scholar question must use its qualified native Claude runtime")
	}
	conn, cancel := context.WithTimeout(ctx, scholarQuestionTimeout)
	defer cancel()
	if _, err := d.client.StartTask(conn, task, protocol.DaemonCapabilityScholarGraphQuestionV1); err != nil {
		return errStartClaimRejected
	}
	pollInterval := d.cancelPollInterval
	if pollInterval <= 0 {
		pollInterval = 5 * time.Second
	}
	cancelled := d.watchTaskCancellation(conn, task.ID, pollInterval, d.logger.With("task_id", task.ID))
	go func() {
		select {
		case <-cancelled:
			cancel()
		case <-conn.Done():
		}
	}()
	err = d.answerScholarQuestion(conn, task, loc)
	select {
	case <-cancelled:
		return errScholarQuestionInactive
	default:
		return err
	}
}

func (d *Daemon) answerScholarQuestion(conn context.Context, task Task, loc scholarQuestionLocator) error {
	brokerDir, err := privateQuestionDir()
	if err != nil {
		return errors.New("private Scholar adapter scratch is unavailable")
	}
	defer os.RemoveAll(brokerDir)
	modelDir, err := privateQuestionDir()
	if err != nil {
		return errors.New("private Scholar model scratch is unavailable")
	}
	defer os.RemoveAll(modelDir)
	if err := d.scholarQuestion.prepareBroker(conn, brokerDir); err != nil {
		return err
	}
	return d.scholarQuestion.answer(conn, d.cfg.ServerBaseURL, task, loc, brokerDir, modelDir)
}

package daemon

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestScholarQuestionProviderRejectsToolsAndOtherModels(t *testing.T) {
	for _, request := range []string{
		`{"model":"claude-sonnet-5","messages":[{}],"tools":[{"name":"Bash"}]}`,
		`{"model":"claude-sonnet-5","messages":[{}],"mcp_servers":[{"name":"other"}]}`,
		`{"model":"claude-sonnet-5","messages":[{}],"tool_choice":{"type":"any"}}`,
		`{"model":"another","messages":[{}]}`,
		`{"model":"claude-sonnet-5","messages":[{"role":"user","content":"x"},{"role":"user","content":"y"}]}`,
		`{"model":"claude-sonnet-5","messages":[{"role":"user","content":"x"}],"tools":[{"name":"Bash"}],"Tools":[]}`,
		`{"model":"claude-sonnet-5","messages":[{"role":"user","content":"x"}],"tools":[{"name":"Bash"}],"tools":[]}`,
		`{"model":"claude-sonnet-5","messages":[{"role":"user","content":[{"type":"tool_result","text":"x"}]}]}`,
	} {
		if toolFreeScholarProviderRequest([]byte(request), "claude-sonnet-5") {
			t.Fatalf("gateway permitted %s", request)
		}
	}
	if !toolFreeScholarProviderRequest([]byte(`{"model":"claude-sonnet-5","messages":[{"role":"user","content":"x"}],"tools":[]}`), "claude-sonnet-5") {
		t.Fatal("gateway refused a one-turn request without tools")
	}
}

func TestScholarQuestionOutputLimitAppliesToProcessStreams(t *testing.T) {
	output := &scholarLimitedBuffer{limit: 12}
	reader := io.LimitReader(strings.NewReader(strings.Repeat("private", 12)), 84)
	if _, err := io.Copy(output, reader); err == nil || output.buffer.Len() > 12 {
		t.Fatal("a subprocess reader bypassed the question output bound")
	}
}

func TestScholarQuestionProcessCredentialsAreSeparated(t *testing.T) {
	t.Setenv("GITHUB_TOKEN", "unrelated-github-key")
	t.Setenv("HTTPS_PROXY", "http://unrelated-proxy")
	runner := &scholarQuestionRunner{
		uvPath: "/approved/uv", provider: "/approved/claude", providerKey: "real-provider-key",
		producerKey: "scholar-machine-key", signingKey: "scholar-signing-key",
	}
	const relayURL = "http://127.0.0.1:1234"
	const relayKey = "one-turn-relay-nonce"
	ctx := context.Background()
	broker := runner.brokerCommand(ctx, t.TempDir(), "http://localhost:8080", Task{AuthToken: "mat_scoped"}, "context")
	model := runner.modelCommand(ctx, t.TempDir(), "claude-sonnet-5", relayURL, 1234, relayKey, nil)
	credentialEnv := func(cmd *exec.Cmd) map[string]string {
		credentials := make(map[string]string)
		for _, entry := range cmd.Environ() {
			name, value, _ := strings.Cut(entry, "=")
			switch name {
			case "GITHUB_TOKEN", "HTTPS_PROXY", "MULTICA_TOKEN", "HARNESS_PRODUCER_API_KEY", "HARNESS_INGEST_SIGNING_KEY", "ANTHROPIC_API_KEY", "ANTHROPIC_BASE_URL":
				credentials[name] = value
			}
			if value == runner.providerKey {
				t.Fatal("a child inherited the daemon's provider credential")
			}
		}
		return credentials
	}
	if !maps.Equal(credentialEnv(broker), map[string]string{
		"MULTICA_TOKEN": "mat_scoped", "HARNESS_PRODUCER_API_KEY": runner.producerKey, "HARNESS_INGEST_SIGNING_KEY": runner.signingKey,
	}) {
		t.Fatal("broker did not receive exactly its task and Scholar credentials")
	}
	if !maps.Equal(credentialEnv(model), map[string]string{"ANTHROPIC_API_KEY": relayKey, "ANTHROPIC_BASE_URL": relayURL}) {
		t.Fatal("model did not receive exactly its loopback relay credential")
	}
}

func TestScholarQuestionSeatbeltCannotReadWriteOrExecuteOutsideScratch(t *testing.T) {
	const probing = "MULTICA_TEST_QUESTION_SEATBELT_PROBE"
	if os.Getenv(probing) == "1" {
		outside := os.Getenv("MULTICA_TEST_QUESTION_OUTSIDE")
		if _, err := os.ReadFile(outside); err == nil {
			t.Fatal("sandbox could read repository evidence directly")
		}
		if err := os.WriteFile(outside, []byte("changed"), 0600); err == nil {
			t.Fatal("sandbox could write the repository")
		}
		if err := exec.Command("/bin/sh", "-c", "exit 0").Run(); err == nil {
			t.Fatal("sandbox could spawn a shell")
		}
		if connection, err := net.DialTimeout("tcp", os.Getenv("MULTICA_TEST_QUESTION_OTHER_PORT"), time.Second); err == nil {
			connection.Close()
			t.Fatal("sandbox could connect outside the provider relay")
		}
		return
	}
	if runtime.GOOS != "darwin" {
		t.Skip("macOS Seatbelt fixture")
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	executable, err = filepath.EvalSymlinks(executable)
	if err != nil {
		t.Fatal(err)
	}
	scratch, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	repo, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(repo, "untouched.txt")
	if err := os.WriteFile(outside, []byte("unchanged"), 0600); err != nil {
		t.Fatal(err)
	}
	relay := httptest.NewServer(http.NotFoundHandler())
	defer relay.Close()
	port := relay.Listener.Addr().(*net.TCPAddr).Port
	other := httptest.NewServer(http.NotFoundHandler())
	defer other.Close()
	command := exec.Command(scholarQuestionSandbox, "-p", scholarQuestionSandboxProfile(executable, scratch, repo, port),
		executable, "-test.run=^TestScholarQuestionSeatbeltCannotReadWriteOrExecuteOutsideScratch$")
	command.Dir = scratch
	command.Env = []string{probing + "=1", "TMPDIR=" + scratch, "HOME=" + scratch, "MULTICA_TEST_QUESTION_OUTSIDE=" + outside,
		"MULTICA_TEST_QUESTION_OTHER_PORT=" + other.Listener.Addr().String()}
	if out, err := command.CombinedOutput(); err != nil {
		t.Fatalf("Seatbelt probe %v: %s", err, out)
	}
}

func TestScholarQuestionQualifiedRunnerAnswersThroughPinnedPublicationAdapter(t *testing.T) {
	publication := os.Getenv("MULTICA_TEST_SCHOLAR_PUBLICATION_REPO")
	if runtime.GOOS != "darwin" || publication == "" {
		t.Skip("requires macOS, a local pinned Publication adapter, and installed Claude")
	}
	claude, err := exec.LookPath("claude")
	if err != nil {
		t.Fatal(err)
	}
	claude, err = filepath.EvalSymlinks(claude)
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(claude)
	if err != nil {
		t.Fatal(err)
	}
	h := sha256.New()
	if _, err := io.Copy(h, file); err != nil {
		t.Fatal(err)
	}
	file.Close()
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	const (
		taskID       = "bfc338cd-2629-4a95-b2a9-4a2200896019"
		questionID   = "1a534a40-14ef-46aa-8b6d-9f8a04c1f578"
		issueID      = "0f63f7c0-8138-4ad5-a167-38bbd09beaf0"
		agentRuntime = "2896af59-a309-4514-bdf4-83c3428b31c4"
		proposalID   = "10eca4db-d31b-41dc-acc6-004a8fa5c8e7"
		answerID     = "c561cb0f-48f7-44e2-b099-a56e27ba794e"
		model        = "claude-sonnet-5"
		reviewPath   = "pipeline-output/wave-passage/05-bilingual-revision.md"
		providerKey  = "fixture-private-provider-key"
		scholarKey   = "fixture-private-harness-key"
		signingKey   = "fixture-private-hmac-secret"
		taskToken    = "mat_fixture_only_question_token"
		question     = "What attribution did the reviewer retain?"
		answer       = "The review retained the named source attribution."
	)
	// Build an isolated Git history for both trusted adapter code and evidence.
	repo, _ := workflowTestRepo(t)
	if err := os.MkdirAll(filepath.Join(repo, "tools"), 0700); err != nil {
		t.Fatal(err)
	}
	trusted := workflowTestGit(t, publication, "rev-parse", "HEAD")
	for _, name := range scholarQuestionBrokerFiles {
		content := workflowTestGit(t, publication, "show", trusted+":tools/"+name)
		if err := os.WriteFile(filepath.Join(repo, "tools", name), []byte(content+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	workflowTestGit(t, repo, "add", "tools")
	workflowTestGit(t, repo, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-m", "Pin Publication adapter")
	adapterRevision := workflowTestGit(t, repo, "rev-parse", "HEAD")
	reviewFile := filepath.Join(repo, filepath.FromSlash(reviewPath))
	if err := os.MkdirAll(filepath.Dir(reviewFile), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(reviewFile, []byte("Pinned evidence: named source attribution.\n"), 0600); err != nil {
		t.Fatal(err)
	}
	workflowTestGit(t, repo, "add", reviewPath)
	workflowTestGit(t, repo, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-m", "Integrate reviewed evidence")
	predecessor := workflowTestGit(t, repo, "rev-parse", "HEAD")
	const dirty = "UNRELATED_DIRTY_REVIEW_TEXT"
	if err := os.WriteFile(reviewFile, []byte(dirty), 0600); err != nil {
		t.Fatal(err)
	}

	loc := scholarQuestionLocator{"graph", questionID, taskID, issueID, taskID, scholarQuestionWorkspace}
	locator, _ := json.Marshal(loc)
	var starts, contextProofs, answerProofs, contextReads, answerWrites, generations, completions atomic.Int32
	var holdProvider, taskCancelled, rejectStart atomic.Bool
	providerPending := make(chan struct{}, 1)
	providerStopped := make(chan struct{}, 1)
	var savedAnswer string
	var answerMu sync.Mutex
	native := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/api/daemon/tasks/" + taskID + "/start":
			if rejectStart.Load() {
				http.Error(w, "stale claim", http.StatusConflict)
				return
			}
			starts.Add(1)
			var start struct {
				Capabilities []string `json:"capabilities"`
			}
			if err := json.NewDecoder(req.Body).Decode(&start); err != nil ||
				len(start.Capabilities) != 1 || start.Capabilities[0] != "scholar-graph-question-v1" {
				t.Errorf("bad restricted native start: %v", err)
			}
			fmt.Fprint(w, "{}")
		case "/api/daemon/tasks/" + taskID + "/status":
			if taskCancelled.Load() {
				fmt.Fprint(w, `{"status":"cancelled"}`)
			} else {
				fmt.Fprint(w, `{"status":"running"}`)
			}
		case "/api/workspaces/" + scholarQuestionWorkspace + "/question-tasks/" + taskID + "/attest":
			if req.Header.Get("Authorization") != "Bearer "+taskToken || starts.Load() == 0 {
				t.Error("attestation escaped its exact native claim")
			}
			var body map[string]any
			if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			if body["action"] == "context" {
				contextProofs.Add(1)
			} else if body["action"] == "answer" {
				answerProofs.Add(1)
			}
			body["operation"], body["agent_id"], body["task_id"] = "scholar_graph_question_v1", scholarQuestionLead, taskID
			body["question_id"], body["application_id"], body["expires_at"] = questionID, taskID, time.Now().Add(time.Minute).Unix()
			body["target"] = map[string]string{"workspace_id": scholarQuestionWorkspace, "issue_id": issueID}
			_ = json.NewEncoder(w).Encode(body)
		case "/api/daemon/tasks/" + taskID + "/complete":
			raw, _ := io.ReadAll(req.Body)
			if strings.Contains(string(raw), answer) || strings.Contains(string(raw), predecessor) || strings.Contains(string(raw), question) {
				t.Error("native completion leaked private material")
			}
			completions.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected native request: %s", req.URL.Path)
			http.NotFound(w, req)
		}
	}))
	defer native.Close()
	scholar := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		raw, _ := io.ReadAll(req.Body)
		mac := hmac.New(sha256.New, []byte(signingKey))
		fmt.Fprintf(mac, "v1\n%s\n", req.Header.Get("X-Report-Timestamp"))
		mac.Write(raw)
		if req.Header.Get("X-Report-Signature") != "v1="+hex.EncodeToString(mac.Sum(nil)) ||
			req.Header.Get("X-Admin-Api-Key") != scholarKey || req.Header.Get("Authorization") != "" {
			t.Error("unexpected Scholar credential binding")
		}
		var body map[string]any
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Error(err)
		}
		proof, ok := body["attestation"].(map[string]any)
		if !ok || proof["task_id"] != taskID || body["question_id"] != questionID {
			t.Error("missing exact task attestation")
		}
		switch req.URL.Path {
		case "/internal/automation/harness/questions/context":
			contextReads.Add(1)
			data, _ := json.Marshal(loc)
			var context map[string]any
			_ = json.Unmarshal(data, &context)
			context["agent_id"], context["book_slug"], context["passage_slug"], context["stage"] = scholarQuestionLead, "wave-book", "wave-passage", "05"
			context["text"], context["proposal_id"], context["proposal_version"], context["generation"] = question, proposalID, 2, 1
			context["proposal_digest"] = strings.Repeat("c", 64)
			context["citations"] = []scholarQuestionCitation{{"Reviewed draft", reviewPath, predecessor}, {"Outside evidence", "base.txt", predecessor}}
			_ = json.NewEncoder(w).Encode(context)
		case "/internal/automation/harness/questions/answers":
			if proof["action"] != "answer" || body["text"] != answer || fmt.Sprint(body["citation_indices"]) != "[0]" {
				t.Error("unexpected informational answer")
			}
			delete(body, "attestation")
			normalized, _ := json.Marshal(body)
			if proof["answer_digest"] != fmt.Sprintf("sha256:%x", sha256.Sum256(normalized)) {
				t.Error("answer proof did not bind the posted answer")
			}
			answerMu.Lock()
			defer answerMu.Unlock()
			if answerWrites.Add(1) == 1 {
				savedAnswer = string(raw)
				// The committed answer exists; lose its first response.
				w.WriteHeader(http.StatusServiceUnavailable)
				fmt.Fprint(w, `{"error":"fixture dropped reply"}`)
				return
			}
			if savedAnswer != string(raw) {
				t.Error("ambiguous answer was not replayed exactly")
			}
			fmt.Fprintf(w, `{"answer":{"id":%q}}`, answerID)
		default:
			t.Errorf("unexpected Scholar request: %s", req.URL.Path)
			http.NotFound(w, req)
		}
	}))
	defer scholar.Close()
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		raw, _ := io.ReadAll(req.Body)
		if req.URL.Path != "/v1/messages" || req.Header.Get("X-Api-Key") != providerKey ||
			!toolFreeScholarProviderRequest(raw, model) || !bytes.Contains(raw, []byte(question)) ||
			!bytes.Contains(raw, []byte("Pinned evidence: named source attribution.")) {
			t.Error("Claude did not receive a qualified pinned tool-free turn")
		}
		for _, private := range []string{dirty, taskToken, signingKey, scholarKey, "Outside evidence", providerKey} {
			if bytes.Contains(raw, []byte(private)) {
				t.Error("model received forbidden source, citation, or credential")
			}
		}
		generations.Add(1)
		if holdProvider.Load() {
			providerPending <- struct{}{}
			<-req.Context().Done()
			providerStopped <- struct{}{}
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		events := []string{
			`{"type":"message_start","message":{"id":"msg_fixture","type":"message","role":"assistant","model":"claude-sonnet-5","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":10,"output_tokens":1}}}`,
			`{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
			fmt.Sprintf(`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":%q}}`,
				fmt.Sprintf(`{"text":%q,"citation_indices":[0]}`, answer)),
			`{"type":"content_block_stop","index":0}`,
			`{"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":4}}`,
			`{"type":"message_stop"}`,
		}
		for _, event := range events {
			var shape struct {
				Type string `json:"type"`
			}
			_ = json.Unmarshal([]byte(event), &shape)
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", shape.Type, event)
			w.(http.Flusher).Flush()
		}
	}))
	defer provider.Close()

	t.Setenv("UV_CACHE_DIR", envOrDefault("MULTICA_TEST_SCHOLAR_UV_CACHE_DIR", filepath.Join(home, ".cache", "uv")))
	t.Setenv("UV_PYTHON_INSTALL_DIR", envOrDefault("MULTICA_TEST_SCHOLAR_UV_PYTHON_DIR", filepath.Join(home, ".local", "share", "uv", "python")))
	t.Setenv("ANTHROPIC_API_KEY", providerKey)
	t.Setenv("ANTHROPIC_BASE_URL", provider.URL)
	t.Setenv("HARNESS_PRODUCER_API_KEY", scholarKey)
	t.Setenv("HARNESS_INGEST_SIGNING_KEY", signingKey)
	t.Setenv("HARNESS_API_URL", scholar.URL)
	t.Setenv("MULTICA_SCHOLAR_QUESTION_REPOSITORY", repo)
	t.Setenv("MULTICA_SCHOLAR_QUESTION_ADAPTER_REVISION", adapterRevision)
	t.Setenv("MULTICA_SCHOLAR_QUESTION_CLAUDE_SHA256", hex.EncodeToString(h.Sum(nil)))
	cfg := Config{ServerBaseURL: native.URL, WorkspacesRoot: t.TempDir(),
		Agents: map[string]AgentEntry{"claude": {Path: claude}}}
	daemon := New(cfg, slog.Default())
	if daemon.scholarQuestion == nil || !daemon.client.scholarQuestionReady {
		t.Fatal("qualified runner did not advertise the native question capability")
	}
	daemon.runtimeIndex[agentRuntime] = Runtime{Provider: "claude"}
	task := Task{ID: taskID, AgentID: scholarQuestionLead, IssueID: issueID, RuntimeID: agentRuntime,
		WorkspaceID: scholarQuestionWorkspace, ProjectID: scholarQuestionProject, StartClaimSupported: true,
		DispatchedAt: time.Now().UTC().Truncate(time.Microsecond).Format(time.RFC3339Nano), AuthToken: taskToken,
		ScholarGraphQuestion: locator, ScholarQuestionEvidenceCommit: predecessor, ScholarQuestionReviewedPath: reviewPath,
		ScholarQuestionModel: model,
	}
	daemon.handleTask(context.Background(), task, 0)
	if starts.Load() != 1 || contextProofs.Load() != 1 || answerProofs.Load() != 1 ||
		contextReads.Load() != 1 || generations.Load() != 1 || answerWrites.Load() != 2 || completions.Load() != 1 {
		t.Fatalf("incomplete native round trip: start=%d context proof=%d answer proof=%d context=%d model=%d answer=%d close=%d",
			starts.Load(), contextProofs.Load(), answerProofs.Load(), contextReads.Load(), generations.Load(), answerWrites.Load(), completions.Load())
	}
	got, err := os.ReadFile(reviewFile)
	if err != nil || string(got) != dirty || workflowTestGit(t, repo, "rev-parse", "HEAD") != predecessor {
		t.Fatal("restricted runner mutated the source checkout")
	}

	holdProvider.Store(true)
	daemon.cancelPollInterval = 25 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		daemon.handleTask(ctx, task, 0)
	}()
	select {
	case <-providerPending:
		taskCancelled.Store(true)
	case <-ctx.Done():
		t.Fatal("second model turn never reached the provider")
	}
	select {
	case <-providerStopped:
	case <-ctx.Done():
		t.Fatal("native task cancellation did not interrupt the provider request")
	}
	select {
	case <-finished:
	case <-ctx.Done():
		t.Fatal("native question runner stayed active after cancellation")
	}
	rejectStart.Store(true)
	daemon.handleTask(context.Background(), task, 0)
	if starts.Load() != 2 || contextProofs.Load() != 2 || contextReads.Load() != 2 || generations.Load() != 2 ||
		answerProofs.Load() != 1 || answerWrites.Load() != 2 || completions.Load() != 1 {
		t.Fatal("the cancelled or stale native claim obtained a late answer or completion")
	}
}

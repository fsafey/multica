package daemon

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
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
	t.Setenv(scholarQuestionProviderKeyEnv, "daemon-provider-secret")
	t.Setenv(scholarQuestionProducerKeyEnv, "daemon-producer-secret")
	t.Setenv(scholarQuestionSigningKeyEnv, "daemon-signing-secret")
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
			case "GITHUB_TOKEN", "HTTPS_PROXY", "MULTICA_TOKEN",
				"HARNESS_PRODUCER_API_KEY", "HARNESS_INGEST_SIGNING_KEY",
				"ANTHROPIC_API_KEY", "ANTHROPIC_BASE_URL",
				scholarQuestionProviderKeyEnv, scholarQuestionProducerKeyEnv, scholarQuestionSigningKeyEnv:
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

func scholarQuestionRunnerFixture(t *testing.T) (Config, string, string, string) {
	t.Helper()
	repo := t.TempDir()
	runGit := func(args ...string) string {
		cmd := exec.Command(scholarQuestionGit, append([]string{"-C", repo}, args...)...)
		cmd.Env = []string{
			"PATH=/usr/bin:/bin",
			"GIT_AUTHOR_NAME=test", "GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=test", "GIT_COMMITTER_EMAIL=test@example.com",
		}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	runGit("init", "-q")
	toolsDir := filepath.Join(repo, "tools")
	if err := os.MkdirAll(toolsDir, 0700); err != nil {
		t.Fatal(err)
	}
	for _, file := range scholarQuestionBrokerFiles {
		if err := os.WriteFile(filepath.Join(toolsDir, file), []byte("# test\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	runGit("add", "tools")
	runGit("commit", "-q", "-m", "fixture")
	pin := runGit("rev-parse", "HEAD")

	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	executable, err = filepath.EvalSymlinks(executable)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(executable)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	digest := hex.EncodeToString(sum[:])

	fakeBin := t.TempDir()
	fakeUV := filepath.Join(fakeBin, "uv")
	if err := os.WriteFile(fakeUV, []byte("#!/bin/sh\nexit 0\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", fakeBin+":"+os.Getenv("PATH"))

	cfg := Config{
		ServerBaseURL: "http://127.0.0.1:8080",
		Agents:        map[string]AgentEntry{"claude": {Path: executable}},
	}
	return cfg, repo, pin, digest
}

func TestScholarQuestionProviderKeyPrefersRunnerOnlyVariable(t *testing.T) {
	t.Setenv("ANTHROPIC_API_KEY", "inherited")
	t.Setenv(scholarQuestionProviderKeyEnv, "")
	if got := scholarQuestionProviderKey(); got != "" {
		t.Fatalf("plain ANTHROPIC_API_KEY fallback = %q, want empty string", got)
	}
	t.Setenv("ANTHROPIC_API_KEY", "")
	t.Setenv(scholarQuestionProviderKeyEnv, "runner-only")
	if got := scholarQuestionProviderKey(); got != "runner-only" {
		t.Fatalf("key = %q, want runner-only", got)
	}

	if runtime.GOOS != "darwin" {
		return
	}
	cfg, repo, pin, digest := scholarQuestionRunnerFixture(t)
	t.Setenv(scholarQuestionProducerKeyEnv, "runner-producer")
	t.Setenv(scholarQuestionSigningKeyEnv, "runner-signing")

	// With only plain ANTHROPIC_API_KEY set, newScholarQuestionRunner must fail closed.
	t.Setenv("ANTHROPIC_API_KEY", "inherited")
	t.Setenv(scholarQuestionProviderKeyEnv, "")
	if _, err := newScholarQuestionRunner(cfg, repo, pin, digest); err == nil {
		t.Fatal("runner accepted plain ANTHROPIC_API_KEY instead of failing closed")
	}

	// With only MULTICA_SCHOLAR_QUESTION_ANTHROPIC_API_KEY set, it is used.
	t.Setenv("ANTHROPIC_API_KEY", "")
	t.Setenv(scholarQuestionProviderKeyEnv, "runner-only")
	runner, err := newScholarQuestionRunner(cfg, repo, pin, digest)
	if err != nil {
		t.Fatalf("newScholarQuestionRunner with %s failed: %v", scholarQuestionProviderKeyEnv, err)
	}
	if runner.providerKey != "runner-only" {
		t.Fatalf("runner.providerKey = %q, want runner-only", runner.providerKey)
	}
}

func TestScholarQuestionHarnessKeysRequireMulticaNamespace(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("macOS Scholar question runner fixture")
	}
	cfg, repo, pin, digest := scholarQuestionRunnerFixture(t)
	t.Setenv(scholarQuestionProviderKeyEnv, "runner-claude-key")

	// Plain HARNESS_* names in the daemon environment must not satisfy the runner.
	t.Setenv("HARNESS_PRODUCER_API_KEY", "legacy-producer")
	t.Setenv("HARNESS_INGEST_SIGNING_KEY", "legacy-signing")
	t.Setenv(scholarQuestionProducerKeyEnv, "")
	t.Setenv(scholarQuestionSigningKeyEnv, "")
	if _, err := newScholarQuestionRunner(cfg, repo, pin, digest); err == nil {
		t.Fatal("runner accepted legacy HARNESS_* names instead of failing closed")
	}

	// Missing either MULTICA_SCHOLAR_QUESTION_HARNESS_* variable must fail closed.
	t.Setenv(scholarQuestionProducerKeyEnv, "runner-producer")
	t.Setenv(scholarQuestionSigningKeyEnv, "")
	if _, err := newScholarQuestionRunner(cfg, repo, pin, digest); err == nil {
		t.Fatal("runner fell back to legacy HARNESS_INGEST_SIGNING_KEY")
	}
	t.Setenv(scholarQuestionProducerKeyEnv, "")
	t.Setenv(scholarQuestionSigningKeyEnv, "runner-signing")
	if _, err := newScholarQuestionRunner(cfg, repo, pin, digest); err == nil {
		t.Fatal("runner fell back to legacy HARNESS_PRODUCER_API_KEY")
	}

	// With both MULTICA_SCHOLAR_QUESTION_HARNESS_* variables set (and no plain
	// HARNESS_* names), the runner initializes and passes plain HARNESS_* names
	// to its broker subprocess.
	t.Setenv("HARNESS_PRODUCER_API_KEY", "")
	t.Setenv("HARNESS_INGEST_SIGNING_KEY", "")
	t.Setenv(scholarQuestionProducerKeyEnv, "runner-producer")
	t.Setenv(scholarQuestionSigningKeyEnv, "runner-signing")
	runner, err := newScholarQuestionRunner(cfg, repo, pin, digest)
	if err != nil {
		t.Fatalf("newScholarQuestionRunner with MULTICA_SCHOLAR_QUESTION_HARNESS_* failed: %v", err)
	}
	if runner.producerKey != "runner-producer" || runner.signingKey != "runner-signing" {
		t.Fatalf("runner loaded wrong keys: producer=%q signing=%q", runner.producerKey, runner.signingKey)
	}
	broker := runner.brokerCommand(context.Background(), t.TempDir(), "http://127.0.0.1:8080", Task{AuthToken: "mat_scoped"}, "context")
	brokerEnv := make(map[string]string)
	for _, entry := range broker.Environ() {
		k, v, _ := strings.Cut(entry, "=")
		brokerEnv[k] = v
	}
	if brokerEnv["HARNESS_PRODUCER_API_KEY"] != "runner-producer" || brokerEnv["HARNESS_INGEST_SIGNING_KEY"] != "runner-signing" {
		t.Fatalf("broker did not receive plain HARNESS_* names: producer=%q signing=%q",
			brokerEnv["HARNESS_PRODUCER_API_KEY"], brokerEnv["HARNESS_INGEST_SIGNING_KEY"])
	}
	if _, leaked := brokerEnv[scholarQuestionProducerKeyEnv]; leaked {
		t.Fatalf("broker received %s", scholarQuestionProducerKeyEnv)
	}
	if _, leaked := brokerEnv[scholarQuestionSigningKeyEnv]; leaked {
		t.Fatalf("broker received %s", scholarQuestionSigningKeyEnv)
	}
}

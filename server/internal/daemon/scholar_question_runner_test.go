package daemon

import (
	"context"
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

func TestScholarQuestionProviderKeyPrefersRunnerOnlyVariable(t *testing.T) {
	t.Setenv("ANTHROPIC_API_KEY", "inherited")
	t.Setenv(scholarQuestionProviderKeyEnv, "")
	if got := scholarQuestionProviderKey(); got != "inherited" {
		t.Fatalf("fallback key = %q, want the inherited ANTHROPIC_API_KEY", got)
	}
	t.Setenv(scholarQuestionProviderKeyEnv, "runner-only")
	if got := scholarQuestionProviderKey(); got != "runner-only" {
		t.Fatalf("key = %q, want the runner-only variable to win", got)
	}
}

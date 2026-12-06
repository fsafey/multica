package daemon

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestGeneralRunnerRefusesNativeScholarQuestionBeforeRuntimeLookup(t *testing.T) {
	reported := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/daemon/tasks/question-task/fail" {
			t.Errorf("unexpected runner action %s %s", r.Method, r.URL.Path)
		}
		var payload map[string]any
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Error(err)
		} else if message, ok := payload["error"].(string); ok {
			reported <- message
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	daemon := &Daemon{client: NewClient(server.URL), logger: slog.Default()}
	daemon.handleTask(context.Background(), Task{
		ID: "question-task", ScholarGraphQuestion: json.RawMessage(`{"transport":"graph"}`),
	}, 0)
	select {
	case message := <-reported:
		if message != "qualified Scholar question runner is unavailable" {
			t.Fatalf("unexpected run result: %s", message)
		}
	default:
		t.Fatal("general runner did not refuse the native question")
	}
}

package handler

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/multica-ai/multica/server/internal/middleware"
	"github.com/multica-ai/multica/server/internal/service"
	"github.com/multica-ai/multica/server/internal/util"
)

func (h *Handler) ScholarCheckerLease(w http.ResponseWriter, r *http.Request) {
	if !service.TrustedScholarCheckerDaemon(middleware.DaemonIDFromContext(r.Context())) {
		writeError(w, http.StatusForbidden, service.ErrScholarCheckerUnauthorized.Error())
		return
	}
	job, ok := h.requireWorkflowIntegrationJob(w, r, chi.URLParam(r, "eventId"))
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"lease_attempt": job.AttemptCount})
}

func (h *Handler) ScholarCheckerProof(w http.ResponseWriter, r *http.Request) {
	workspaceID, ok := parseUUIDOrBadRequest(w, chi.URLParam(r, "id"), "workspace_id")
	if !ok {
		return
	}
	runID, ok := parseUUIDOrBadRequest(w, chi.URLParam(r, "runId"), "run_id")
	if !ok {
		return
	}
	nodeID, ok := parseUUIDOrBadRequest(w, chi.URLParam(r, "nodeId"), "node_id")
	if !ok {
		return
	}
	var request struct {
		Binding service.ScholarGateEnvelope `json:"binding"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 24<<10))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil || !errors.Is(decoder.Decode(new(json.RawMessage)), io.EOF) {
		writeError(w, http.StatusBadRequest, "invalid Scholar checker proof request")
		return
	}
	var member, task, agent string
	if r.Header.Get("X-Actor-Source") == "task_token" {
		if r.Header.Get("X-Workspace-ID") != util.UUIDToString(workspaceID) || r.Header.Get("X-Task-ID") == "" {
			writeError(w, http.StatusForbidden, service.ErrScholarCheckerUnauthorized.Error())
			return
		}
		task, agent = r.Header.Get("X-Task-ID"), r.Header.Get("X-Agent-ID")
	} else {
		member = requestUserID(r)
	}
	proof, err := h.WorkflowService.IssueScholarCheckerProof(r.Context(), workspaceID, runID, nodeID, member, task, agent, request.Binding)
	switch {
	case errors.Is(err, service.ErrScholarCheckerUnauthorized):
		writeError(w, http.StatusForbidden, err.Error())
	case errors.Is(err, service.ErrScholarCheckerUnavailable):
		writeError(w, http.StatusConflict, err.Error())
	case err != nil:
		writeError(w, http.StatusServiceUnavailable, "Scholar checker proof unavailable")
	default:
		writeJSON(w, http.StatusOK, map[string]any{"checker_proof": proof})
	}
}

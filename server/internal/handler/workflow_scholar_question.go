package handler

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/multica-ai/multica/server/internal/service"
	"github.com/multica-ai/multica/server/internal/util"
)

func readScholarQuestionRequest(w http.ResponseWriter, r *http.Request, request any) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64*1024))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(request); err == nil && errors.Is(decoder.Decode(new(json.RawMessage)), io.EOF) {
		return true
	}
	writeError(w, http.StatusBadRequest, "invalid Scholar question request")
	return false
}

func writeScholarQuestionError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, service.ErrScholarQuestionUnauthorized):
		writeError(w, http.StatusForbidden, err.Error())
	case errors.Is(err, service.ErrScholarQuestionObsolete):
		writeError(w, http.StatusConflict, err.Error())
	case errors.Is(err, service.ErrScholarQuestionPaused), errors.Is(err, service.ErrScholarQuestionMissing), errors.Is(err, service.ErrScholarGateNoSigner):
		writeError(w, http.StatusServiceUnavailable, err.Error())
	default:
		writeError(w, http.StatusServiceUnavailable, "Scholar question task unavailable")
	}
}

func (h *Handler) DispatchScholarQuestion(w http.ResponseWriter, r *http.Request) {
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
		Authorization   service.ScholarGateEnvelope `json:"authorization"`
		ObservationOnly bool                        `json:"observation_only,omitempty"`
	}
	if !readScholarQuestionRequest(w, r, &request) {
		return
	}
	receipt, err := h.WorkflowService.DispatchScholarQuestion(r.Context(), workspaceID, runID, nodeID,
		requestUserID(r), request.Authorization, request.ObservationOnly)
	if err != nil {
		writeScholarQuestionError(w, err)
		return
	}
	if receipt.Disposition == "dispatched" && receipt.TaskID != nil && !request.ObservationOnly {
		if task, readErr := h.Queries.GetAgentTask(r.Context(), util.MustParseUUID(*receipt.TaskID)); readErr == nil {
			h.TaskService.NotifyTaskEnqueued(r.Context(), task)
		}
	}
	writeJSON(w, http.StatusOK, receipt)
}

func (h *Handler) AttestScholarQuestion(w http.ResponseWriter, r *http.Request) {
	workspaceID, ok := parseUUIDOrBadRequest(w, chi.URLParam(r, "id"), "workspace_id")
	if !ok {
		return
	}
	taskID, ok := parseUUIDOrBadRequest(w, chi.URLParam(r, "taskId"), "task_id")
	if !ok {
		return
	}
	if r.Header.Get("X-Actor-Source") != "task_token" ||
		r.Header.Get("X-Workspace-ID") != util.UUIDToString(workspaceID) ||
		r.Header.Get("X-Task-ID") != util.UUIDToString(taskID) {
		writeScholarQuestionError(w, service.ErrScholarQuestionUnauthorized)
		return
	}
	var request service.ScholarQuestionAttestRequest
	if !readScholarQuestionRequest(w, r, &request) {
		return
	}
	proof, err := h.WorkflowService.AttestScholarQuestion(r.Context(), workspaceID, taskID,
		r.Header.Get("X-Task-ID"), r.Header.Get("X-Agent-ID"), request)
	if err != nil {
		writeScholarQuestionError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, proof)
}

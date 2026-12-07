package handler

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/multica-ai/multica/server/internal/service"
	"github.com/multica-ai/multica/server/internal/util"
)

func writeScholarRebuildError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, service.ErrScholarGateUnauthorized):
		writeError(w, http.StatusForbidden, err.Error())
	case errors.Is(err, service.ErrScholarRebuildConflict):
		writeError(w, http.StatusConflict, err.Error())
	case errors.Is(err, pgx.ErrNoRows):
		writeError(w, http.StatusNotFound, "Scholar rebuild or source evidence not found")
	default:
		writeError(w, http.StatusServiceUnavailable, "Scholar rebuild unavailable")
	}
}

func (h *Handler) RequestScholarRebuild(w http.ResponseWriter, r *http.Request) {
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
		Authorization service.ScholarGateEnvelope `json:"authorization"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64*1024))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil || !errors.Is(decoder.Decode(new(json.RawMessage)), io.EOF) {
		writeError(w, http.StatusBadRequest, "invalid Scholar rebuild request")
		return
	}
	result, err := h.WorkflowService.RequestScholarRebuild(r.Context(), workspaceID, runID, nodeID,
		requestUserID(r), request.Authorization)
	if err != nil {
		writeScholarRebuildError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (h *Handler) ReadScholarRebuild(w http.ResponseWriter, r *http.Request) {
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
	operationID, ok := parseUUIDOrBadRequest(w, chi.URLParam(r, "operationId"), "operation_id")
	if !ok {
		return
	}
	result, err := h.WorkflowService.ReadScholarRebuild(r.Context(), workspaceID, runID, nodeID, util.UUIDToString(operationID))
	if err != nil {
		writeScholarRebuildError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

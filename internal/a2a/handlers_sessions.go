package a2a

import (
	"database/sql"
	"errors"
	"net/http"
	"time"

	"cli2a2a/internal/core"
)

type createSessionRequest struct {
	AgentID       string `json:"agent_id"`
	WorkspaceMode string `json:"workspace_mode"`
	WorkspacePath string `json:"workspace_path,omitempty"`
}

type sessionResponse struct {
	ID            string    `json:"id"`
	AgentID       string    `json:"agent_id"`
	WorkspaceMode string    `json:"workspace_mode"`
	WorkspacePath string    `json:"workspace_path,omitempty"`
	Status        string    `json:"status"`
	CreatedAt     time.Time `json:"created_at,omitempty"`
	UpdatedAt     time.Time `json:"updated_at,omitempty"`
}

func (s *server) handleCreateSession(w http.ResponseWriter, r *http.Request) {
	if s.service == nil {
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}

	var req createSessionRequest
	if err := decodeJSONBody(r, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	session, err := s.service.CreateSession(r.Context(), core.CreateSessionInput{
		AgentID:       req.AgentID,
		WorkspaceMode: core.WorkspaceMode(req.WorkspaceMode),
		WorkspacePath: req.WorkspacePath,
	})
	if err != nil {
		writeServiceError(w, err)
		return
	}

	writeJSON(w, http.StatusCreated, sessionResponseFromCore(session))
}

func sessionResponseFromCore(session core.Session) sessionResponse {
	return sessionResponse{
		ID:            session.ID,
		AgentID:       session.AgentID,
		WorkspaceMode: string(session.WorkspaceMode),
		WorkspacePath: session.WorkspacePath,
		Status:        session.Status,
		CreatedAt:     session.CreatedAt.UTC(),
		UpdatedAt:     session.UpdatedAt.UTC(),
	}
}

func writeServiceError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	message := err.Error()

	switch {
	case errors.Is(err, sql.ErrNoRows):
		status = http.StatusNotFound
	case isValidationError(err):
		status = http.StatusBadRequest
	}

	http.Error(w, message, status)
}

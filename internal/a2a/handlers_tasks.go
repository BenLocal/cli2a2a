package a2a

import (
	"net/http"
	"time"

	"cli2a2a/internal/core"
)

type submitTaskRequest struct {
	Message string `json:"message"`
}

type taskResponse struct {
	ID            string     `json:"id"`
	SessionID     string     `json:"session_id"`
	InputPayload  string     `json:"input_payload,omitempty"`
	State         string     `json:"state"`
	StartedAt     *time.Time `json:"started_at,omitempty"`
	EndedAt       *time.Time `json:"ended_at,omitempty"`
	FailureReason string     `json:"failure_reason,omitempty"`
}

func (s *server) handleSubmitTask(w http.ResponseWriter, r *http.Request) {
	if s.service == nil {
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}

	sessionID := r.PathValue("id")
	var req submitTaskRequest
	if err := decodeJSONBody(r, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	stream, err := s.service.SubmitTask(r.Context(), core.SubmitTaskInput{
		SessionID: sessionID,
		Message:   req.Message,
	})
	if err != nil {
		writeServiceError(w, err)
		return
	}

	writeJSON(w, http.StatusAccepted, taskResponseFromCore(stream.Task()))
}

func (s *server) handleSessionEvents(w http.ResponseWriter, r *http.Request) {
	if s.service == nil {
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}

	events, err := s.service.ListSessionEvents(r.Context(), r.PathValue("id"))
	if err != nil {
		writeServiceError(w, err)
		return
	}

	writeSSEEvents(w, events)
}

func (s *server) handleCancelTask(w http.ResponseWriter, r *http.Request) {
	if s.service == nil {
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}

	if err := s.service.InterruptTask(r.Context(), r.PathValue("id"), r.PathValue("taskID")); err != nil {
		writeServiceError(w, err)
		return
	}

	w.WriteHeader(http.StatusAccepted)
}

func taskResponseFromCore(task core.Task) taskResponse {
	var startedAt *time.Time
	if task.StartedAt != nil {
		ts := task.StartedAt.UTC()
		startedAt = &ts
	}

	var endedAt *time.Time
	if task.EndedAt != nil {
		ts := task.EndedAt.UTC()
		endedAt = &ts
	}

	var failureReason string
	if task.FailureReason != nil {
		failureReason = *task.FailureReason
	}

	return taskResponse{
		ID:            task.ID,
		SessionID:     task.SessionID,
		InputPayload:  task.InputPayload,
		State:         string(task.State),
		StartedAt:     startedAt,
		EndedAt:       endedAt,
		FailureReason: failureReason,
	}
}

package unit_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"cli2a2a/internal/a2a"
	"cli2a2a/internal/core"
	runtimeapi "cli2a2a/internal/runtime"
)

func TestHealthEndpoint(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rr := httptest.NewRecorder()

	a2a.NewServer().ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
}

func TestHealthEndpointRejectsNonGET(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/healthz", nil)
	rr := httptest.NewRecorder()

	a2a.NewServer().ServeHTTP(rr, req)

	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rr.Code)
	}
}

func TestAgentsDiscoveryHandler(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/agents", nil)
	rr := httptest.NewRecorder()

	a2a.NewServer().ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	var got map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}

	agents, ok := got["agents"].([]any)
	if !ok {
		t.Fatalf("expected agents array, got %T", got["agents"])
	}
	if len(agents) == 0 {
		t.Fatal("expected at least one agent")
	}

	first, ok := agents[0].(map[string]any)
	if !ok {
		t.Fatalf("expected agent object, got %T", agents[0])
	}
	if first["id"] != "codex-agent" {
		t.Fatalf("expected agent id %q, got %v", "codex-agent", first["id"])
	}
}

func TestCreateSessionHandler(t *testing.T) {
	svc := &fakeA2AService{
		createSessionResult: core.Session{
			ID:            "session-123",
			AgentID:       "codex-agent",
			WorkspaceMode: core.WorkspaceModeEphemeral,
			Status:        core.SessionStatusActive,
			CreatedAt:     time.Unix(10, 0).UTC(),
			UpdatedAt:     time.Unix(10, 0).UTC(),
		},
	}

	req := httptest.NewRequest(http.MethodPost, "/sessions", strings.NewReader(`{"agent_id":"codex-agent","workspace_mode":"ephemeral"}`))
	rr := httptest.NewRecorder()

	a2a.NewServer(svc).ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d", rr.Code)
	}

	var got map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if got["id"] != "session-123" {
		t.Fatalf("expected session id %q, got %v", "session-123", got["id"])
	}
	if svc.createSessionInput.AgentID != "codex-agent" {
		t.Fatalf("expected agent id %q, got %q", "codex-agent", svc.createSessionInput.AgentID)
	}
	if svc.createSessionInput.WorkspaceMode != core.WorkspaceModeEphemeral {
		t.Fatalf("expected workspace mode %q, got %q", core.WorkspaceModeEphemeral, svc.createSessionInput.WorkspaceMode)
	}
}

func TestCreateSessionRejectsTrailingJSON(t *testing.T) {
	svc := &fakeA2AService{}

	req := httptest.NewRequest(http.MethodPost, "/sessions", strings.NewReader(`{"agent_id":"codex-agent","workspace_mode":"ephemeral"} {"extra":true}`))
	rr := httptest.NewRecorder()

	a2a.NewServer(svc).ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rr.Code)
	}
}

func TestCreateSessionRejectsMalformedJSON(t *testing.T) {
	svc := &fakeA2AService{}

	req := httptest.NewRequest(http.MethodPost, "/sessions", strings.NewReader(`{"agent_id":"codex-agent",`))
	rr := httptest.NewRecorder()

	a2a.NewServer(svc).ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rr.Code)
	}
}

func TestSubmitTaskHandler(t *testing.T) {
	svc := &fakeA2AService{
		submitTaskResult: fakeTaskStream{
			task: core.Task{
				ID:           "task-123",
				SessionID:    "session-123",
				InputPayload: `{"message":"inspect repo"}`,
				State:        core.TaskStarting,
				StartedAt:    timePtr(time.Unix(20, 0).UTC()),
			},
		},
	}

	req := httptest.NewRequest(http.MethodPost, "/sessions/session-123/tasks", strings.NewReader(`{"message":"inspect repo"}`))
	rr := httptest.NewRecorder()

	a2a.NewServer(svc).ServeHTTP(rr, req)

	if rr.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", rr.Code)
	}

	var got map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if got["id"] != "task-123" {
		t.Fatalf("expected task id %q, got %v", "task-123", got["id"])
	}
	if got["state"] != string(core.TaskStarting) {
		t.Fatalf("expected task state %q, got %v", core.TaskStarting, got["state"])
	}
	if svc.submitTaskInput.SessionID != "session-123" {
		t.Fatalf("expected session id %q, got %q", "session-123", svc.submitTaskInput.SessionID)
	}
}

func TestSubmitTaskMissingSessionReturns404(t *testing.T) {
	svc := &fakeA2AService{submitTaskErr: sql.ErrNoRows}

	req := httptest.NewRequest(http.MethodPost, "/sessions/session-123/tasks", strings.NewReader(`{"message":"inspect repo"}`))
	rr := httptest.NewRecorder()

	a2a.NewServer(svc).ServeHTTP(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rr.Code)
	}
}

func TestReplayEventsHandler(t *testing.T) {
	svc := &fakeA2AService{
		events: []runtimeapi.Event{
			{
				ID:         "event-1",
				SessionID:  "session-123",
				SequenceNo: 1,
				Type:       runtimeapi.EventTypeTaskStarted,
				Payload:    json.RawMessage(`{"message":"inspect repo"}`),
				CreatedAt:  time.Unix(30, 0).UTC(),
			},
		},
	}

	req := httptest.NewRequest(http.MethodGet, "/sessions/session-123/events", nil)
	rr := httptest.NewRecorder()

	a2a.NewServer(svc).ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
	if ct := rr.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("expected SSE content type, got %q", ct)
	}
	body := rr.Body.String()
	if !strings.Contains(body, "event: task.started") {
		t.Fatalf("expected SSE event type, got %q", body)
	}
	if !strings.Contains(body, `data: {"id":"event-1"`) {
		t.Fatalf("expected SSE event payload, got %q", body)
	}
}

func TestCancelTaskHandler(t *testing.T) {
	svc := &fakeA2AService{}

	req := httptest.NewRequest(http.MethodPost, "/sessions/session-123/tasks/task-123/cancel", nil)
	rr := httptest.NewRecorder()

	a2a.NewServer(svc).ServeHTTP(rr, req)

	if rr.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", rr.Code)
	}
	if svc.cancelSessionID != "session-123" {
		t.Fatalf("expected session id %q, got %q", "session-123", svc.cancelSessionID)
	}
	if svc.cancelTaskID != "task-123" {
		t.Fatalf("expected task id %q, got %q", "task-123", svc.cancelTaskID)
	}
}

func TestCancelTaskMissingTaskReturns404(t *testing.T) {
	svc := &fakeA2AService{cancelErr: sql.ErrNoRows}

	req := httptest.NewRequest(http.MethodPost, "/sessions/session-123/tasks/task-123/cancel", nil)
	rr := httptest.NewRecorder()

	a2a.NewServer(svc).ServeHTTP(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rr.Code)
	}
}

type fakeA2AService struct {
	createSessionInput  core.CreateSessionInput
	createSessionResult core.Session
	submitTaskInput     core.SubmitTaskInput
	submitTaskResult    fakeTaskStream
	events              []runtimeapi.Event
	cancelSessionID     string
	cancelTaskID        string
	submitTaskErr       error
	cancelErr           error
}

func (f *fakeA2AService) CreateSession(ctx context.Context, in core.CreateSessionInput) (core.Session, error) {
	if err := ctx.Err(); err != nil {
		return core.Session{}, err
	}
	f.createSessionInput = in
	return f.createSessionResult, nil
}

func (f *fakeA2AService) SubmitTask(ctx context.Context, in core.SubmitTaskInput) (a2a.TaskStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.submitTaskInput = in
	if f.submitTaskErr != nil {
		return nil, f.submitTaskErr
	}
	return &f.submitTaskResult, nil
}

func (f *fakeA2AService) ListSessionEvents(ctx context.Context, sessionID string) ([]runtimeapi.Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if sessionID == "" {
		return nil, errors.New("session id is required")
	}
	return f.events, nil
}

func (f *fakeA2AService) InterruptTask(ctx context.Context, sessionID, taskID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.cancelErr != nil {
		return f.cancelErr
	}
	f.cancelSessionID = sessionID
	f.cancelTaskID = taskID
	return nil
}

type fakeTaskStream struct {
	task   core.Task
	events []runtimeapi.Event
	index  int
}

func (s *fakeTaskStream) Recv(context.Context) (runtimeapi.Event, error) {
	if s.index >= len(s.events) {
		return runtimeapi.Event{}, io.EOF
	}

	event := s.events[s.index]
	s.index++
	return event, nil
}

func (s *fakeTaskStream) Close() error {
	return nil
}

func (s *fakeTaskStream) Task() core.Task {
	return s.task
}

func timePtr(t time.Time) *time.Time {
	return &t
}

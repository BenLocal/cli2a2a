package integration_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cli2a2a/internal/core"
	runtimeapi "cli2a2a/internal/runtime"
	"cli2a2a/internal/store/sqlite"
	"cli2a2a/internal/testutil/fakeruntime"
	"cli2a2a/internal/workspace"
)

func TestFakeRuntime_SendUserMessageReturnsDeterministicStream(t *testing.T) {
	t.Parallel()

	rt := fakeruntime.New()
	ctx := context.Background()

	session, err := rt.CreateOrResumeSession(ctx, runtimeapi.CreateOrResumeSessionRequest{
		SessionID:     "session-1",
		AgentID:       "agent-1",
		WorkspaceMode: runtimeapi.WorkspaceModeEphemeral,
		WorkspacePath: "/tmp/workspace",
	})
	if err != nil {
		t.Fatalf("create session: %v", err)
	}

	if session.ID != "session-1" {
		t.Fatalf("expected session id %q, got %q", "session-1", session.ID)
	}
	if session.AgentID != "agent-1" {
		t.Fatalf("expected agent id %q, got %q", "agent-1", session.AgentID)
	}
	if session.WorkspaceMode != runtimeapi.WorkspaceModeEphemeral {
		t.Fatalf("expected workspace mode %q, got %q", runtimeapi.WorkspaceModeEphemeral, session.WorkspaceMode)
	}

	stream, err := rt.SendUserMessage(ctx, runtimeapi.SendUserMessageRequest{
		SessionID: session.ID,
		TaskID:    "task-1",
		Message:   "hello world",
	})
	if err != nil {
		t.Fatalf("send user message: %v", err)
	}

	got := collectEvents(t, stream)
	want := []runtimeapi.Event{
		{
			ID:         "event-0001",
			SessionID:  session.ID,
			TaskID:     stringPtr("task-1"),
			SequenceNo: 1,
			Type:       runtimeapi.EventTypeTaskStarted,
			Payload:    json.RawMessage(`{"message":"hello world"}`),
			CreatedAt:  time.Unix(1_700_000_000, 0).UTC(),
		},
		{
			ID:         "event-0002",
			SessionID:  session.ID,
			TaskID:     stringPtr("task-1"),
			SequenceNo: 2,
			Type:       runtimeapi.EventTypeTaskOutput,
			Payload:    json.RawMessage(`{"content":"ack: hello world"}`),
			CreatedAt:  time.Unix(1_700_000_001, 0).UTC(),
		},
		{
			ID:         "event-0003",
			SessionID:  session.ID,
			TaskID:     stringPtr("task-1"),
			SequenceNo: 3,
			Type:       runtimeapi.EventTypeTaskCompleted,
			Payload:    json.RawMessage(`{"result":"completed"}`),
			CreatedAt:  time.Unix(1_700_000_002, 0).UTC(),
		},
	}

	if len(got) != len(want) {
		t.Fatalf("expected %d events, got %d", len(want), len(got))
	}
	for i := range want {
		assertEventEqual(t, want[i], got[i])
	}

	if _, err := stream.Recv(ctx); err != io.EOF {
		t.Fatalf("expected EOF after stream exhaustion, got %v", err)
	}
}

func TestFakeRuntime_InterruptTaskEmitsInterruptedEvent(t *testing.T) {
	t.Parallel()

	rt := fakeruntime.New()
	ctx := context.Background()

	session, err := rt.CreateOrResumeSession(ctx, runtimeapi.CreateOrResumeSessionRequest{
		SessionID:     "session-interrupt",
		AgentID:       "agent-1",
		WorkspaceMode: runtimeapi.WorkspaceModeEphemeral,
		WorkspacePath: "/tmp/workspace",
	})
	if err != nil {
		t.Fatalf("create session: %v", err)
	}

	stream, err := rt.SendUserMessage(ctx, runtimeapi.SendUserMessageRequest{
		SessionID: session.ID,
		TaskID:    "task-1",
		Message:   "hello world",
	})
	if err != nil {
		t.Fatalf("send user message: %v", err)
	}

	first, err := stream.Recv(ctx)
	if err != nil {
		t.Fatalf("recv first event: %v", err)
	}
	if first.Type != runtimeapi.EventTypeTaskStarted {
		t.Fatalf("expected first event type %q, got %q", runtimeapi.EventTypeTaskStarted, first.Type)
	}

	if err := rt.InterruptTask(ctx, runtimeapi.InterruptTaskRequest{
		SessionID: session.ID,
		TaskID:    "task-1",
	}); err != nil {
		t.Fatalf("interrupt task: %v", err)
	}

	interrupted, err := stream.Recv(ctx)
	if err != nil {
		t.Fatalf("recv interrupted event: %v", err)
	}
	if interrupted.Type != runtimeapi.EventTypeTaskInterrupted {
		t.Fatalf("expected interrupted event type %q, got %q", runtimeapi.EventTypeTaskInterrupted, interrupted.Type)
	}
	if interrupted.SequenceNo != 2 {
		t.Fatalf("expected interrupted sequence 2, got %d", interrupted.SequenceNo)
	}
	if _, err := stream.Recv(ctx); err != io.EOF {
		t.Fatalf("expected EOF after interrupted event, got %v", err)
	}
}

func TestFakeRuntime_CreateOrResumeSessionRejectsConflictingValues(t *testing.T) {
	t.Parallel()

	rt := fakeruntime.New()
	ctx := context.Background()

	_, err := rt.CreateOrResumeSession(ctx, runtimeapi.CreateOrResumeSessionRequest{
		SessionID:     "session-resume",
		AgentID:       "agent-1",
		WorkspaceMode: runtimeapi.WorkspaceModeEphemeral,
		WorkspacePath: "/tmp/workspace",
	})
	if err != nil {
		t.Fatalf("create session: %v", err)
	}

	_, err = rt.CreateOrResumeSession(ctx, runtimeapi.CreateOrResumeSessionRequest{
		SessionID:     "session-resume",
		AgentID:       "agent-2",
		WorkspaceMode: runtimeapi.WorkspaceModeBind,
		WorkspacePath: "/tmp/other-workspace",
	})
	if err == nil {
		t.Fatal("expected conflicting resume to fail")
	}
	if !strings.Contains(err.Error(), "conflict") {
		t.Fatalf("expected conflict error, got %v", err)
	}
}

func TestFakeRuntime_ShutdownSessionPreventsReuseAndMessages(t *testing.T) {
	t.Parallel()

	rt := fakeruntime.New()
	ctx := context.Background()

	session, err := rt.CreateOrResumeSession(ctx, runtimeapi.CreateOrResumeSessionRequest{
		SessionID:     "session-shutdown",
		AgentID:       "agent-1",
		WorkspaceMode: runtimeapi.WorkspaceModeEphemeral,
		WorkspacePath: "/tmp/workspace",
	})
	if err != nil {
		t.Fatalf("create session: %v", err)
	}

	if err := rt.ShutdownSession(ctx, runtimeapi.ShutdownSessionRequest{SessionID: session.ID}); err != nil {
		t.Fatalf("shutdown session: %v", err)
	}

	if _, err := rt.CreateOrResumeSession(ctx, runtimeapi.CreateOrResumeSessionRequest{
		SessionID:     session.ID,
		AgentID:       "agent-1",
		WorkspaceMode: runtimeapi.WorkspaceModeEphemeral,
		WorkspacePath: "/tmp/workspace",
	}); err == nil {
		t.Fatal("expected resume after shutdown to fail")
	}

	if _, err := rt.SendUserMessage(ctx, runtimeapi.SendUserMessageRequest{
		SessionID: session.ID,
		TaskID:    "task-1",
		Message:   "hello again",
	}); err == nil {
		t.Fatal("expected send after shutdown to fail")
	}
}

func collectEvents(t *testing.T, stream runtimeapi.EventStream) []runtimeapi.Event {
	t.Helper()

	var events []runtimeapi.Event
	for {
		event, err := stream.Recv(context.Background())
		if err == io.EOF {
			return events
		}
		if err != nil {
			t.Fatalf("recv event: %v", err)
		}
		events = append(events, event)
	}
}

func assertEventEqual(t *testing.T, want, got runtimeapi.Event) {
	t.Helper()

	if want.ID != got.ID {
		t.Fatalf("expected event id %q, got %q", want.ID, got.ID)
	}
	if want.SessionID != got.SessionID {
		t.Fatalf("expected session id %q, got %q", want.SessionID, got.SessionID)
	}
	if want.SequenceNo != got.SequenceNo {
		t.Fatalf("expected sequence %d, got %d", want.SequenceNo, got.SequenceNo)
	}
	if want.Type != got.Type {
		t.Fatalf("expected type %q, got %q", want.Type, got.Type)
	}
	if want.TaskID == nil || got.TaskID == nil {
		if want.TaskID != got.TaskID {
			t.Fatalf("expected task id %v, got %v", want.TaskID, got.TaskID)
		}
	} else if *want.TaskID != *got.TaskID {
		t.Fatalf("expected task id %q, got %q", *want.TaskID, *got.TaskID)
	}
	if string(want.Payload) != string(got.Payload) {
		t.Fatalf("expected payload %s, got %s", want.Payload, got.Payload)
	}
	if !want.CreatedAt.Equal(got.CreatedAt) {
		t.Fatalf("expected created_at %s, got %s", want.CreatedAt, got.CreatedAt)
	}
}

func stringPtr(v string) *string {
	return &v
}

func TestService_CreateSessionPersistsAndPreparesWorkspace(t *testing.T) {
	t.Parallel()

	svc, sessionRepo, _, _, _ := newTestService(t)
	ctx := context.Background()

	session, err := svc.CreateSession(ctx, core.CreateSessionInput{
		AgentID:       "codex-agent",
		WorkspaceMode: core.WorkspaceModeEphemeral,
	})
	if err != nil {
		t.Fatalf("create session: %v", err)
	}

	loaded, err := sessionRepo.Get(ctx, session.ID)
	if err != nil {
		t.Fatalf("load session: %v", err)
	}

	if loaded.ID != session.ID {
		t.Fatalf("expected session id %q, got %q", session.ID, loaded.ID)
	}
	if loaded.AgentID != "codex-agent" {
		t.Fatalf("expected agent id %q, got %q", "codex-agent", loaded.AgentID)
	}
	if loaded.WorkspaceMode != string(core.WorkspaceModeEphemeral) {
		t.Fatalf("expected workspace mode %q, got %q", core.WorkspaceModeEphemeral, loaded.WorkspaceMode)
	}
	if loaded.WorkspacePath == "" {
		t.Fatal("expected workspace path to be populated")
	}
	if _, err := os.Stat(loaded.WorkspacePath); err != nil {
		t.Fatalf("expected prepared workspace to exist: %v", err)
	}
}

func TestService_SubmitTaskPersistsEventsAndReturnsTerminalEvent(t *testing.T) {
	t.Parallel()

	svc, sessionRepo, taskRepo, eventRepo, _ := newTestService(t)
	ctx := context.Background()

	session, err := svc.CreateSession(ctx, core.CreateSessionInput{
		AgentID:       "codex-agent",
		WorkspaceMode: core.WorkspaceModeEphemeral,
	})
	if err != nil {
		t.Fatalf("create session: %v", err)
	}

	if _, err := sessionRepo.Get(ctx, session.ID); err != nil {
		t.Fatalf("load session: %v", err)
	}

	stream, err := svc.SubmitTask(ctx, core.SubmitTaskInput{
		SessionID: session.ID,
		Message:   "inspect repo",
	})
	if err != nil {
		t.Fatalf("submit task: %v", err)
	}

	events := collectEvents(t, stream)
	if len(events) == 0 {
		t.Fatal("expected streamed events")
	}
	if events[len(events)-1].Type != runtimeapi.EventTypeTaskCompleted {
		t.Fatalf("expected terminal completed event, got %q", events[len(events)-1].Type)
	}
	if got := stream.Task().State; got != core.TaskCompleted {
		t.Fatalf("expected task state %q, got %q", core.TaskCompleted, got)
	}

	task, err := taskRepo.Get(ctx, stream.Task().ID)
	if err != nil {
		t.Fatalf("load task: %v", err)
	}
	if task.Status != string(core.TaskCompleted) {
		t.Fatalf("expected persisted task status %q, got %q", core.TaskCompleted, task.Status)
	}
	if task.EndedAt == nil {
		t.Fatal("expected completed task to have ended_at")
	}
	if task.InputPayload != `{"message":"inspect repo"}` {
		t.Fatalf("expected task payload to be persisted, got %s", task.InputPayload)
	}

	persistedEvents, err := eventRepo.ListBySessionID(ctx, session.ID)
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	if len(persistedEvents) != len(events) {
		t.Fatalf("expected %d persisted events, got %d", len(events), len(persistedEvents))
	}
	for i := range events {
		assertEventEqual(t, events[i], sqliteEventToRuntimeEvent(persistedEvents[i]))
	}
}

func newTestService(t *testing.T) (*core.Service, *sqlite.SessionRepo, *sqlite.TaskRepo, *sqlite.EventRepo, *runtimeapi.FakeAdapter) {
	t.Helper()

	db := openSQLiteTestDB(t)
	t.Cleanup(func() {
		_ = db.Close()
	})

	sessions := sqlite.NewSessionRepo(db)
	tasks := sqlite.NewTaskRepo(db)
	events := sqlite.NewEventRepo(db)
	rt := fakeruntime.New()
	mgr := mustNewWorkspaceManager(t)

	return core.NewService(core.Deps{
		Sessions:   sessions,
		Tasks:      tasks,
		Events:     events,
		Runtime:    rt,
		Workspaces: mgr,
	}), sessions, tasks, events, rt
}

func openSQLiteTestDB(t *testing.T) *sql.DB {
	t.Helper()

	dsn := filepath.Join(t.TempDir(), "store.db")
	db, err := sqlite.Open(dsn)
	if err != nil {
		t.Fatalf("open sqlite db: %v", err)
	}

	return db
}

func mustNewWorkspaceManager(t *testing.T) *workspace.Manager {
	t.Helper()

	root := filepath.Join(t.TempDir(), "workspaces")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatalf("create workspace root: %v", err)
	}

	mgr, err := workspace.NewManager(root)
	if err != nil {
		t.Fatalf("create workspace manager: %v", err)
	}
	return mgr
}

func sqliteEventToRuntimeEvent(event sqlite.Event) runtimeapi.Event {
	return runtimeapi.Event{
		ID:         event.ID,
		SessionID:  event.SessionID,
		TaskID:     event.TaskID,
		SequenceNo: event.SequenceNo,
		Type:       runtimeapi.EventType(event.EventType),
		Payload:    json.RawMessage(event.Payload),
		CreatedAt:  event.CreatedAt,
	}
}

package integration_test

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"

	runtimeapi "cli2a2a/internal/runtime"
	"cli2a2a/internal/testutil/fakeruntime"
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

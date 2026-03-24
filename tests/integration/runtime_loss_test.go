package integration_test

import (
	"context"
	"errors"
	"testing"

	"cli2a2a/internal/core"
	runtimeapi "cli2a2a/internal/runtime"
)

func TestService_SubmitTaskMarksRuntimeLostWhenRuntimeUnavailableDuringSubmit(t *testing.T) {
	t.Parallel()

	svc, _, taskRepo, _, rt := newTestService(t)
	ctx := context.Background()

	session, err := svc.CreateSession(ctx, core.CreateSessionInput{
		AgentID:       "codex-agent",
		WorkspaceMode: core.WorkspaceModeEphemeral,
	})
	if err != nil {
		t.Fatalf("create session: %v", err)
	}

	rt.FailNextSendUserMessage()

	stream, err := svc.SubmitTask(ctx, core.SubmitTaskInput{
		SessionID: session.ID,
		Message:   "inspect repo",
	})
	if !errors.Is(err, runtimeapi.ErrUnavailable) {
		t.Fatalf("expected runtime unavailable error, got %v", err)
	}
	if stream == nil {
		t.Fatal("expected task stream even when runtime becomes unavailable")
	}
	if got := stream.Task().State; got != core.TaskRuntimeLost {
		t.Fatalf("expected task state %q, got %q", core.TaskRuntimeLost, got)
	}

	task, err := taskRepo.Get(ctx, stream.Task().ID)
	if err != nil {
		t.Fatalf("load task: %v", err)
	}
	if task.Status != string(core.TaskRuntimeLost) {
		t.Fatalf("expected persisted task status %q, got %q", core.TaskRuntimeLost, task.Status)
	}
}

func TestService_SubmitTaskMarksRuntimeLostWhenStreamDrops(t *testing.T) {
	t.Parallel()

	svc, _, taskRepo, _, rt := newTestService(t)
	ctx := context.Background()

	session, err := svc.CreateSession(ctx, core.CreateSessionInput{
		AgentID:       "codex-agent",
		WorkspaceMode: core.WorkspaceModeEphemeral,
	})
	if err != nil {
		t.Fatalf("create session: %v", err)
	}

	rt.FailNextStreamAfterFirstEvent()

	stream, err := svc.SubmitTask(ctx, core.SubmitTaskInput{
		SessionID: session.ID,
		Message:   "inspect repo",
	})
	if err != nil {
		t.Fatalf("submit task: %v", err)
	}

	first, err := stream.Recv(ctx)
	if err != nil {
		t.Fatalf("recv first event: %v", err)
	}
	if first.Type != runtimeapi.EventTypeTaskStarted {
		t.Fatalf("expected first event type %q, got %q", runtimeapi.EventTypeTaskStarted, first.Type)
	}

	_, err = stream.Recv(ctx)
	if !errors.Is(err, runtimeapi.ErrUnavailable) {
		t.Fatalf("expected runtime unavailable error, got %v", err)
	}
	if got := stream.Task().State; got != core.TaskRuntimeLost {
		t.Fatalf("expected task state %q, got %q", core.TaskRuntimeLost, got)
	}

	task, err := taskRepo.Get(ctx, stream.Task().ID)
	if err != nil {
		t.Fatalf("load task: %v", err)
	}
	if task.Status != string(core.TaskRuntimeLost) {
		t.Fatalf("expected persisted task status %q, got %q", core.TaskRuntimeLost, task.Status)
	}
	if task.EndedAt == nil {
		t.Fatal("expected runtime-lost task to have ended_at")
	}
}

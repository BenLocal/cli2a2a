package integration_test

import (
	"context"
	"database/sql"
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

func TestService_CreateSessionRollsBackWhenRuntimeHandshakeFails(t *testing.T) {
	t.Parallel()

	svc, sessionRepo, _, _, rt := newTestService(t)
	ctx := context.Background()

	rt.FailNextCreateOrResumeSession()

	if _, err := svc.CreateSession(ctx, core.CreateSessionInput{
		AgentID:       "codex-agent",
		WorkspaceMode: core.WorkspaceModeEphemeral,
	}); !errors.Is(err, runtimeapi.ErrUnavailable) {
		t.Fatalf("expected runtime unavailable error, got %v", err)
	}

	if _, err := sessionRepo.Get(ctx, "session-000001"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected no persisted session after rollback, got %v", err)
	}
}

func TestService_SubmitTaskRecvCancelledContextLeavesTaskStateUnchanged(t *testing.T) {
	t.Parallel()

	svc, _, taskRepo, _, _ := newTestService(t)
	ctx := context.Background()

	session, err := svc.CreateSession(ctx, core.CreateSessionInput{
		AgentID:       "codex-agent",
		WorkspaceMode: core.WorkspaceModeEphemeral,
	})
	if err != nil {
		t.Fatalf("create session: %v", err)
	}

	stream, err := svc.SubmitTask(ctx, core.SubmitTaskInput{
		SessionID: session.ID,
		Message:   "inspect repo",
	})
	if err != nil {
		t.Fatalf("submit task: %v", err)
	}

	recvCtx, cancel := context.WithCancel(ctx)
	cancel()

	if _, err := stream.Recv(recvCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context canceled error, got %v", err)
	}

	task, err := taskRepo.Get(ctx, stream.Task().ID)
	if err != nil {
		t.Fatalf("load task: %v", err)
	}
	if task.Status != string(core.TaskStarting) {
		t.Fatalf("expected persisted task status to remain %q, got %q", core.TaskStarting, task.Status)
	}
	if task.EndedAt != nil {
		t.Fatalf("expected cancelled recv not to persist ended_at, got %v", task.EndedAt)
	}
}

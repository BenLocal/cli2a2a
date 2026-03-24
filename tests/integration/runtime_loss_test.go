package integration_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"cli2a2a/internal/core"
	runtimeapi "cli2a2a/internal/runtime"
	"cli2a2a/internal/store/sqlite"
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

	svc, _, taskRepo, _, rt := newGatedService(t)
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

	rt.ReleaseAll()
	waitForStreamDone(t, stream.Done())
}

func TestService_SubmitTaskPersistsToTerminalWithoutCallerDraining(t *testing.T) {
	t.Parallel()

	svc, _, taskRepo, eventRepo, _ := newTestService(t)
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

	waitForStreamDone(t, stream.Done())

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

	events, err := eventRepo.ListBySessionID(ctx, session.ID)
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	if len(events) != 3 {
		t.Fatalf("expected 3 persisted events without draining caller stream, got %d", len(events))
	}
}

func TestService_SubmitTaskCloseClosesUnderlyingRuntimeStreamWithoutRuntimeLoss(t *testing.T) {
	t.Parallel()

	svc, _, taskRepo, rt := newBlockingClosableService(t)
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

	closed := make(chan error, 1)
	go func() {
		closed <- stream.Close()
	}()

	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("close stream: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for stream close")
	}

	waitForStreamDone(t, stream.Done())
	if !rt.stream.isClosed() {
		t.Fatal("expected underlying runtime stream to be closed")
	}

	task, err := taskRepo.Get(ctx, stream.Task().ID)
	if err != nil {
		t.Fatalf("load task: %v", err)
	}
	if task.Status != string(core.TaskStarting) {
		t.Fatalf("expected task to remain in starting state, got %q", task.Status)
	}
	if task.EndedAt != nil {
		t.Fatalf("expected no terminal timestamp after close, got %v", task.EndedAt)
	}
}

type blockingClosableRuntime struct {
	stream *blockingClosableEventStream
}

type blockingClosableEventStream struct {
	closed    chan struct{}
	closeOnce sync.Once
}

func newBlockingClosableService(t *testing.T) (*core.Service, *sqlite.SessionRepo, *sqlite.TaskRepo, *blockingClosableRuntime) {
	t.Helper()

	db := openSQLiteTestDB(t)
	t.Cleanup(func() {
		_ = db.Close()
	})

	sessions := sqlite.NewSessionRepo(db)
	tasks := sqlite.NewTaskRepo(db)
	events := sqlite.NewEventRepo(db)
	rt := &blockingClosableRuntime{
		stream: &blockingClosableEventStream{
			closed: make(chan struct{}),
		},
	}
	mgr := mustNewWorkspaceManager(t)

	return core.NewService(core.Deps{
		Sessions:   sessions,
		Tasks:      tasks,
		Events:     events,
		Runtime:    rt,
		Workspaces: mgr,
	}), sessions, tasks, rt
}

func (r *blockingClosableRuntime) CreateOrResumeSession(ctx context.Context, req runtimeapi.CreateOrResumeSessionRequest) (runtimeapi.Session, error) {
	if err := ctx.Err(); err != nil {
		return runtimeapi.Session{}, err
	}
	return runtimeapi.Session{
		ID:            req.SessionID,
		AgentID:       req.AgentID,
		WorkspaceMode: req.WorkspaceMode,
		WorkspacePath: req.WorkspacePath,
	}, nil
}

func (r *blockingClosableRuntime) SendUserMessage(ctx context.Context, req runtimeapi.SendUserMessageRequest) (runtimeapi.EventStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return r.stream, nil
}

func (r *blockingClosableRuntime) InterruptTask(context.Context, runtimeapi.InterruptTaskRequest) error {
	return nil
}

func (r *blockingClosableRuntime) ShutdownSession(context.Context, runtimeapi.ShutdownSessionRequest) error {
	return nil
}

func (s *blockingClosableEventStream) Recv(context.Context) (runtimeapi.Event, error) {
	<-s.closed
	return runtimeapi.Event{}, io.EOF
}

func (s *blockingClosableEventStream) Close() error {
	s.closeOnce.Do(func() {
		close(s.closed)
	})
	return nil
}

func (s *blockingClosableEventStream) isClosed() bool {
	select {
	case <-s.closed:
		return true
	default:
		return false
	}
}

type closableGatedRuntime struct {
	allowFirst  chan struct{}
	allowSecond chan struct{}
}

type closableGatedEventStream struct {
	allowFirst  chan struct{}
	allowSecond chan struct{}
	sessionID   string
	taskID      string
	message     string
	index       int
}

func newClosableGatedService(t *testing.T) (*core.Service, *sqlite.SessionRepo, *sqlite.TaskRepo, *sqlite.EventRepo, *closableGatedRuntime) {
	t.Helper()

	db := openSQLiteTestDB(t)
	t.Cleanup(func() {
		_ = db.Close()
	})

	sessions := sqlite.NewSessionRepo(db)
	tasks := sqlite.NewTaskRepo(db)
	events := sqlite.NewEventRepo(db)
	rt := &closableGatedRuntime{
		allowFirst:  make(chan struct{}),
		allowSecond: make(chan struct{}),
	}
	mgr := mustNewWorkspaceManager(t)

	return core.NewService(core.Deps{
		Sessions:   sessions,
		Tasks:      tasks,
		Events:     events,
		Runtime:    rt,
		Workspaces: mgr,
	}), sessions, tasks, events, rt
}

func (r *closableGatedRuntime) CreateOrResumeSession(ctx context.Context, req runtimeapi.CreateOrResumeSessionRequest) (runtimeapi.Session, error) {
	if err := ctx.Err(); err != nil {
		return runtimeapi.Session{}, err
	}
	return runtimeapi.Session{
		ID:            req.SessionID,
		AgentID:       req.AgentID,
		WorkspaceMode: req.WorkspaceMode,
		WorkspacePath: req.WorkspacePath,
	}, nil
}

func (r *closableGatedRuntime) SendUserMessage(ctx context.Context, req runtimeapi.SendUserMessageRequest) (runtimeapi.EventStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &closableGatedEventStream{
		allowFirst:  r.allowFirst,
		allowSecond: r.allowSecond,
		sessionID:   req.SessionID,
		taskID:      req.TaskID,
		message:     req.Message,
	}, nil
}

func (r *closableGatedRuntime) InterruptTask(context.Context, runtimeapi.InterruptTaskRequest) error {
	return nil
}

func (r *closableGatedRuntime) ShutdownSession(context.Context, runtimeapi.ShutdownSessionRequest) error {
	return nil
}

func (s *closableGatedEventStream) Recv(ctx context.Context) (runtimeapi.Event, error) {
	switch s.index {
	case 0:
		if err := waitOnGate(ctx, s.allowFirst); err != nil {
			return runtimeapi.Event{}, err
		}
		s.index++
		return runtimeapi.Event{
			ID:         "event-0001",
			SessionID:  s.sessionID,
			TaskID:     stringPtr(s.taskID),
			SequenceNo: 1,
			Type:       runtimeapi.EventTypeTaskStarted,
			Payload:    json.RawMessage(`{"message":"` + s.message + `"}`),
		}, nil
	case 1:
		if err := waitOnGate(ctx, s.allowSecond); err != nil {
			return runtimeapi.Event{}, err
		}
		s.index++
		return runtimeapi.Event{
			ID:         "event-0002",
			SessionID:  s.sessionID,
			TaskID:     stringPtr(s.taskID),
			SequenceNo: 2,
			Type:       runtimeapi.EventTypeTaskCompleted,
			Payload:    json.RawMessage(`{"result":"completed"}`),
		}, nil
	default:
		return runtimeapi.Event{}, io.EOF
	}
}

func (s *closableGatedEventStream) Close() error {
	return nil
}

func (r *closableGatedRuntime) ReleaseFirst() {
	close(r.allowFirst)
}

type gatedRuntime struct {
	allowFirst  chan struct{}
	allowSecond chan struct{}
}

type gatedEventStream struct {
	allowFirst  chan struct{}
	allowSecond chan struct{}
	sessionID   string
	taskID      string
	message     string
	index       int
}

func newGatedService(t *testing.T) (*core.Service, *sqlite.SessionRepo, *sqlite.TaskRepo, *sqlite.EventRepo, *gatedRuntime) {
	t.Helper()

	db := openSQLiteTestDB(t)
	t.Cleanup(func() {
		_ = db.Close()
	})

	sessions := sqlite.NewSessionRepo(db)
	tasks := sqlite.NewTaskRepo(db)
	events := sqlite.NewEventRepo(db)
	rt := &gatedRuntime{
		allowFirst:  make(chan struct{}),
		allowSecond: make(chan struct{}),
	}
	mgr := mustNewWorkspaceManager(t)

	return core.NewService(core.Deps{
		Sessions:   sessions,
		Tasks:      tasks,
		Events:     events,
		Runtime:    rt,
		Workspaces: mgr,
	}), sessions, tasks, events, rt
}

func (r *gatedRuntime) CreateOrResumeSession(ctx context.Context, req runtimeapi.CreateOrResumeSessionRequest) (runtimeapi.Session, error) {
	if err := ctx.Err(); err != nil {
		return runtimeapi.Session{}, err
	}
	return runtimeapi.Session{
		ID:            req.SessionID,
		AgentID:       req.AgentID,
		WorkspaceMode: req.WorkspaceMode,
		WorkspacePath: req.WorkspacePath,
	}, nil
}

func (r *gatedRuntime) SendUserMessage(ctx context.Context, req runtimeapi.SendUserMessageRequest) (runtimeapi.EventStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &gatedEventStream{
		allowFirst:  r.allowFirst,
		allowSecond: r.allowSecond,
		sessionID:   req.SessionID,
		taskID:      req.TaskID,
		message:     req.Message,
	}, nil
}

func (r *gatedRuntime) InterruptTask(context.Context, runtimeapi.InterruptTaskRequest) error {
	return nil
}

func (r *gatedRuntime) ShutdownSession(context.Context, runtimeapi.ShutdownSessionRequest) error {
	return nil
}

func (s *gatedEventStream) Recv(ctx context.Context) (runtimeapi.Event, error) {
	switch s.index {
	case 0:
		if err := waitOnGate(ctx, s.allowFirst); err != nil {
			return runtimeapi.Event{}, err
		}
		s.index++
		return runtimeapi.Event{
			ID:         "event-0001",
			SessionID:  s.sessionID,
			TaskID:     stringPtr(s.taskID),
			SequenceNo: 1,
			Type:       runtimeapi.EventTypeTaskStarted,
			Payload:    json.RawMessage(`{"message":"` + s.message + `"}`),
		}, nil
	case 1:
		if err := waitOnGate(ctx, s.allowSecond); err != nil {
			return runtimeapi.Event{}, err
		}
		s.index++
		return runtimeapi.Event{
			ID:         "event-0002",
			SessionID:  s.sessionID,
			TaskID:     stringPtr(s.taskID),
			SequenceNo: 2,
			Type:       runtimeapi.EventTypeTaskCompleted,
			Payload:    json.RawMessage(`{"result":"completed"}`),
		}, nil
	default:
		return runtimeapi.Event{}, io.EOF
	}
}

func (s *gatedEventStream) Close() error {
	return nil
}

func (r *gatedRuntime) ReleaseAll() {
	close(r.allowFirst)
	close(r.allowSecond)
}

func waitOnGate(ctx context.Context, gate <-chan struct{}) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-gate:
		return nil
	}
}

func waitForStreamDone(t *testing.T, done <-chan struct{}) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	select {
	case <-done:
		return
	case <-ctx.Done():
		t.Fatal("timed out waiting for background stream to finish")
	}
}

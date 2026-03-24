package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"cli2a2a/internal/runtime"
	"cli2a2a/internal/store/sqlite"
	"cli2a2a/internal/workspace"
)

type SessionRepository interface {
	Create(context.Context, sqlite.Session) (sqlite.Session, error)
	Delete(context.Context, string) error
	Get(context.Context, string) (sqlite.Session, error)
}

type TaskRepository interface {
	Create(context.Context, sqlite.Task) (sqlite.Task, error)
	Update(context.Context, sqlite.Task) (sqlite.Task, error)
	Get(context.Context, string) (sqlite.Task, error)
}

type EventRepository interface {
	Create(context.Context, sqlite.Event) (sqlite.Event, error)
	ListBySessionID(context.Context, string) ([]sqlite.Event, error)
}

type WorkspaceManager interface {
	Prepare(context.Context, workspace.Request) (workspace.Workspace, error)
}

type Deps struct {
	Sessions   SessionRepository
	Tasks      TaskRepository
	Events     EventRepository
	Runtime    runtime.Runtime
	Workspaces WorkspaceManager
	Now        func() time.Time
	NewID      func(prefix string) string
}

type Service struct {
	sessions   SessionRepository
	tasks      TaskRepository
	events     EventRepository
	runtime    runtime.Runtime
	workspaces WorkspaceManager
	now        func() time.Time
	idFactory  func(prefix string) string
	nextID     uint64
}

type TaskStream struct {
	mu       sync.Mutex
	task     Task
	stream   runtime.EventStream
	tasks    TaskRepository
	events   EventRepository
	terminal bool
}

func NewService(deps Deps) *Service {
	svc := &Service{
		sessions:   deps.Sessions,
		tasks:      deps.Tasks,
		events:     deps.Events,
		runtime:    deps.Runtime,
		workspaces: deps.Workspaces,
		now:        deps.Now,
		idFactory:  deps.NewID,
	}
	if svc.now == nil {
		svc.now = func() time.Time { return time.Now().UTC() }
	}

	return svc
}

func (s *Service) CreateSession(ctx context.Context, in CreateSessionInput) (Session, error) {
	if in.AgentID == "" {
		return Session{}, errors.New("agent id is required")
	}
	if s.workspaces == nil {
		return Session{}, errors.New("workspace manager is required")
	}

	sessionID := s.newID("session")
	prepared, err := s.workspaces.Prepare(ctx, workspace.Request{
		Mode:      workspace.WorkspaceMode(in.WorkspaceMode),
		SessionID: sessionID,
		HostPath:  in.WorkspacePath,
	})
	if err != nil {
		return Session{}, err
	}

	now := s.now()
	persisted, err := s.sessions.Create(ctx, sqlite.Session{
		ID:            sessionID,
		AgentID:       in.AgentID,
		WorkspaceMode: string(prepared.Mode),
		WorkspacePath: prepared.HostPath,
		Status:        SessionStatusActive,
		CreatedAt:     now,
		UpdatedAt:     now,
	})
	if err != nil {
		return Session{}, err
	}

	if s.runtime == nil {
		return Session{}, errors.New("runtime is required")
	}
	if _, err := s.runtime.CreateOrResumeSession(ctx, runtime.CreateOrResumeSessionRequest{
		SessionID:     persisted.ID,
		AgentID:       persisted.AgentID,
		WorkspaceMode: runtime.WorkspaceMode(persisted.WorkspaceMode),
		WorkspacePath: persisted.WorkspacePath,
	}); err != nil {
		if cleanupErr := s.sessions.Delete(context.Background(), persisted.ID); cleanupErr != nil {
			return Session{}, fmt.Errorf("%w; cleanup session %q: %v", err, persisted.ID, cleanupErr)
		}
		if prepared.Mode == workspace.WorkspaceEphemeral {
			_ = os.RemoveAll(prepared.HostPath)
		}
		return Session{}, err
	}

	return Session{
		ID:            persisted.ID,
		AgentID:       persisted.AgentID,
		WorkspaceMode: WorkspaceMode(persisted.WorkspaceMode),
		WorkspacePath: persisted.WorkspacePath,
		Status:        persisted.Status,
		CreatedAt:     persisted.CreatedAt,
		UpdatedAt:     persisted.UpdatedAt,
	}, nil
}

func (s *Service) SubmitTask(ctx context.Context, in SubmitTaskInput) (*TaskStream, error) {
	if in.SessionID == "" {
		return nil, errors.New("session id is required")
	}
	if in.Message == "" {
		return nil, errors.New("message is required")
	}
	if s.runtime == nil {
		return nil, errors.New("runtime is required")
	}

	if _, err := s.sessions.Get(ctx, in.SessionID); err != nil {
		return nil, err
	}

	taskID := s.newID("task")
	now := s.now()
	inputPayload, err := json.Marshal(struct {
		Message string `json:"message"`
	}{Message: in.Message})
	if err != nil {
		return nil, err
	}

	stream, sendErr := s.runtime.SendUserMessage(ctx, runtime.SendUserMessageRequest{
		SessionID: in.SessionID,
		TaskID:    taskID,
		Message:   in.Message,
	})

	task := Task{
		ID:           taskID,
		SessionID:    in.SessionID,
		InputPayload: string(inputPayload),
		State:        TaskStarting,
		StartedAt:    &now,
	}

	if sendErr != nil {
		task = s.taskFromRuntimeError(task, sendErr, now)
		if _, createErr := s.tasks.Create(ctx, taskToRecord(task)); createErr != nil {
			return nil, createErr
		}
		return &TaskStream{task: task, events: s.events}, sendErr
	}

	if _, err := s.tasks.Create(ctx, taskToRecord(task)); err != nil {
		_ = stream.Close()
		return nil, err
	}

	return &TaskStream{
		task:   task,
		stream: stream,
		tasks:  s.tasks,
		events: s.events,
	}, nil
}

func (s *Service) newID(prefix string) string {
	if s.idFactory != nil {
		return s.idFactory(prefix)
	}
	seq := atomic.AddUint64(&s.nextID, 1)
	return fmt.Sprintf("%s-%06d", prefix, seq)
}

func (s *Service) taskFromRuntimeError(task Task, err error, now time.Time) Task {
	task.EndedAt = &now
	if errors.Is(err, runtime.ErrUnavailable) {
		task.State = TaskRuntimeLost
		reason := err.Error()
		task.FailureReason = &reason
		return task
	}

	task.State = TaskFailed
	reason := err.Error()
	task.FailureReason = &reason
	return task
}

func taskToRecord(task Task) sqlite.Task {
	return sqlite.Task{
		ID:            task.ID,
		SessionID:     task.SessionID,
		InputPayload:  task.InputPayload,
		Status:        string(task.State),
		StartedAt:     task.StartedAt,
		EndedAt:       task.EndedAt,
		FailureReason: task.FailureReason,
	}
}

func (s *TaskStream) Recv(ctx context.Context) (runtime.Event, error) {
	if s.stream == nil {
		return runtime.Event{}, io.EOF
	}

	event, err := s.stream.Recv(ctx)
	if err != nil {
		if isCallerContextErr(err) {
			return runtime.Event{}, err
		}
		s.markRuntimeLoss(err)
		if persistErr := s.persistTask(ctx); persistErr != nil {
			return runtime.Event{}, persistErr
		}
		return runtime.Event{}, err
	}

	if err := s.persistEvent(ctx, event); err != nil {
		s.markFailed(err)
		if persistErr := s.persistTask(ctx); persistErr != nil {
			return runtime.Event{}, persistErr
		}
		return runtime.Event{}, err
	}

	s.applyEvent(event)
	if err := s.persistTask(ctx); err != nil {
		return runtime.Event{}, err
	}
	return event, nil
}

func (s *TaskStream) Close() error {
	if s.stream == nil {
		return nil
	}
	return s.stream.Close()
}

func (s *TaskStream) Task() Task {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.task
}

func (s *TaskStream) persistEvent(ctx context.Context, event runtime.Event) error {
	if s.events == nil {
		return nil
	}

	_, err := s.events.Create(ctx, sqlite.Event{
		ID:         event.ID,
		SessionID:  event.SessionID,
		TaskID:     event.TaskID,
		SequenceNo: event.SequenceNo,
		EventType:  string(event.Type),
		Payload:    string(event.Payload),
		CreatedAt:  event.CreatedAt,
	})
	return err
}

func (s *TaskStream) persistTask(ctx context.Context) error {
	if s.tasks == nil {
		return nil
	}

	s.mu.Lock()
	task := s.task
	s.mu.Unlock()

	updated, err := s.tasks.Update(ctx, taskToRecord(task))
	if err != nil {
		return err
	}

	s.mu.Lock()
	s.task = taskFromRecord(updated)
	s.mu.Unlock()

	return nil
}

func (s *TaskStream) applyEvent(event runtime.Event) {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch event.Type {
	case runtime.EventTypeTaskStarted:
		s.task.State = TaskStarting
	case runtime.EventTypeTaskOutput:
		s.task.State = TaskStreaming
	case runtime.EventTypeTaskCompleted:
		s.task.State = TaskCompleted
		s.terminal = true
		end := event.CreatedAt.UTC()
		s.task.EndedAt = &end
	case runtime.EventTypeTaskInterrupted:
		s.task.State = TaskCancelled
		s.terminal = true
		end := event.CreatedAt.UTC()
		s.task.EndedAt = &end
	}
}

func (s *TaskStream) markRuntimeLoss(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.terminal {
		return
	}

	s.terminal = true
	s.task.State = TaskRuntimeLost
	now := time.Now().UTC()
	s.task.EndedAt = &now
	reason := err.Error()
	s.task.FailureReason = &reason
}

func (s *TaskStream) markFailed(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.terminal = true
	s.task.State = TaskFailed
	now := time.Now().UTC()
	s.task.EndedAt = &now
	reason := err.Error()
	s.task.FailureReason = &reason
}

func taskFromRecord(task sqlite.Task) Task {
	return Task{
		ID:            task.ID,
		SessionID:     task.SessionID,
		InputPayload:  task.InputPayload,
		State:         TaskState(task.Status),
		StartedAt:     task.StartedAt,
		EndedAt:       task.EndedAt,
		FailureReason: task.FailureReason,
	}
}

func isCallerContextErr(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

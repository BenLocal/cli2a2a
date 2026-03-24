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
	mu        sync.Mutex
	task      Task
	tasks     TaskRepository
	events    EventRepository
	stream    runtime.EventStream
	pending   []runtime.Event
	notify    chan struct{}
	done      chan struct{}
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once
	closing   bool
	streamErr error
	terminal  bool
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
		ts := newTaskStream(task, nil, s.tasks, s.events)
		ts.closeDone()
		return ts, sendErr
	}

	if _, err := s.tasks.Create(ctx, taskToRecord(task)); err != nil {
		_ = stream.Close()
		return nil, err
	}

	return newTaskStream(task, stream, s.tasks, s.events), nil
}

func (s *Service) InterruptTask(ctx context.Context, sessionID, taskID string) error {
	if sessionID == "" {
		return errors.New("session id is required")
	}
	if taskID == "" {
		return errors.New("task id is required")
	}
	if s.runtime == nil {
		return errors.New("runtime is required")
	}
	if s.tasks == nil {
		return errors.New("tasks repository is required")
	}

	task, err := s.tasks.Get(ctx, taskID)
	if err != nil {
		return err
	}
	if task.SessionID != sessionID {
		return fmt.Errorf("task %q does not belong to session %q", taskID, sessionID)
	}

	return s.runtime.InterruptTask(ctx, runtime.InterruptTaskRequest{
		SessionID: sessionID,
		TaskID:    taskID,
	})
}

func (s *Service) ListSessionEvents(ctx context.Context, sessionID string) ([]runtime.Event, error) {
	if sessionID == "" {
		return nil, errors.New("session id is required")
	}
	if s.sessions == nil {
		return nil, errors.New("sessions repository is required")
	}
	if s.events == nil {
		return nil, errors.New("events repository is required")
	}

	if _, err := s.sessions.Get(ctx, sessionID); err != nil {
		return nil, err
	}

	records, err := s.events.ListBySessionID(ctx, sessionID)
	if err != nil {
		return nil, err
	}

	events := make([]runtime.Event, 0, len(records))
	for _, record := range records {
		events = append(events, runtime.Event{
			ID:         record.ID,
			SessionID:  record.SessionID,
			TaskID:     record.TaskID,
			SequenceNo: record.SequenceNo,
			Type:       runtime.EventType(record.EventType),
			Payload:    []byte(record.Payload),
			CreatedAt:  record.CreatedAt,
		})
	}

	return events, nil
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
	for {
		s.mu.Lock()
		if len(s.pending) > 0 {
			event := s.pending[0]
			s.pending = s.pending[1:]
			s.mu.Unlock()
			return event, nil
		}
		done := s.isDoneLocked()
		streamErr := s.streamErr
		notify := s.notify
		s.mu.Unlock()

		if done {
			if streamErr != nil {
				return runtime.Event{}, streamErr
			}
			return runtime.Event{}, io.EOF
		}

		select {
		case <-ctx.Done():
			return runtime.Event{}, ctx.Err()
		case <-notify:
		case <-s.done:
			s.mu.Lock()
			streamErr := s.streamErr
			s.mu.Unlock()
			if streamErr != nil {
				return runtime.Event{}, streamErr
			}
			return runtime.Event{}, io.EOF
		}
	}
}

func (s *TaskStream) Close() error {
	s.mu.Lock()
	s.closing = true
	if s.cancel != nil {
		s.cancel()
		s.cancel = nil
	}
	stream := s.stream
	done := s.done
	s.mu.Unlock()

	s.closeOnce.Do(func() {
		if stream != nil {
			_ = stream.Close()
		}
	})

	s.wg.Wait()
	select {
	case <-done:
	default:
	}
	return nil
}

func (s *TaskStream) Task() Task {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.task
}

func (s *TaskStream) Done() <-chan struct{} {
	return s.done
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

func (s *TaskStream) enqueue(event runtime.Event) {
	s.mu.Lock()
	s.pending = append(s.pending, event)
	notify := s.notify
	s.mu.Unlock()

	select {
	case notify <- struct{}{}:
	default:
	}
}

func (s *TaskStream) closeDone() {
	select {
	case <-s.done:
	default:
		close(s.done)
	}
}

func (s *TaskStream) isDoneLocked() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

func (s *TaskStream) isClosing() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.closing
}

func newTaskStream(task Task, stream runtime.EventStream, tasks TaskRepository, events EventRepository) *TaskStream {
	ctx, cancel := context.WithCancel(context.Background())
	ts := &TaskStream{
		task:   task,
		tasks:  tasks,
		events: events,
		stream: stream,
		notify: make(chan struct{}, 1),
		done:   make(chan struct{}),
		cancel: cancel,
	}
	if stream == nil {
		return ts
	}

	ts.wg.Add(1)
	go ts.pump(ctx, stream)
	return ts
}

func (s *TaskStream) pump(ctx context.Context, stream runtime.EventStream) {
	defer s.wg.Done()
	defer s.closeDone()

	for {
		event, err := stream.Recv(ctx)
		if err != nil {
			if s.isClosing() {
				return
			}
			if errors.Is(err, context.Canceled) {
				return
			}
			if err == io.EOF {
				if !s.isTerminal() {
					s.markRuntimeLoss(err)
					_ = s.persistTask(context.Background())
				}
				return
			}
			s.markRuntimeLoss(err)
			_ = s.persistTask(context.Background())
			return
		}

		if err := s.persistEvent(context.Background(), event); err != nil {
			s.markFailed(err)
			_ = s.persistTask(context.Background())
			return
		}

		s.applyEvent(event)
		if err := s.persistTask(context.Background()); err != nil {
			s.markFailed(err)
			_ = s.persistTask(context.Background())
			return
		}

		s.enqueue(event)
	}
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

func (s *TaskStream) isTerminal() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.terminal
}

func (s *TaskStream) markRuntimeLoss(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.terminal {
		return
	}

	s.terminal = true
	s.streamErr = err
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
	s.streamErr = err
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

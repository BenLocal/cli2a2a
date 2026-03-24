package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"
)

type FakeAdapter struct {
	mu                       sync.Mutex
	sessions                 map[string]*fakeSession
	nextEvent                int64
	baseTime                 time.Time
	failNextCreateOrResume   bool
	failNextSendUserMessage  bool
	failNextStreamAfterFirst bool
}

type fakeSession struct {
	session            Session
	shutdown           bool
	nextSequenceNo     int64
	activeTaskID       string
	interruptRequested bool
}

type fakeEventStream struct {
	adapter        *FakeAdapter
	sessionID      string
	taskID         string
	events         []eventBlueprint
	index          int
	closed         bool
	failAfterFirst bool
	failed         bool
}

type eventBlueprint struct {
	Type    EventType
	Payload any
}

type taskStartedPayload struct {
	Message string `json:"message"`
}

type taskOutputPayload struct {
	Content string `json:"content"`
}

type taskCompletedPayload struct {
	Result string `json:"result"`
}

type taskInterruptedPayload struct {
	Reason string `json:"reason"`
}

func NewFakeAdapter() *FakeAdapter {
	return &FakeAdapter{
		sessions: make(map[string]*fakeSession),
		baseTime: time.Unix(1_700_000_000, 0).UTC(),
	}
}

func (f *FakeAdapter) FailNextSendUserMessage() {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.failNextSendUserMessage = true
}

func (f *FakeAdapter) FailNextCreateOrResumeSession() {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.failNextCreateOrResume = true
}

func (f *FakeAdapter) FailNextStreamAfterFirstEvent() {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.failNextStreamAfterFirst = true
}

func (f *FakeAdapter) CreateOrResumeSession(ctx context.Context, req CreateOrResumeSessionRequest) (Session, error) {
	if err := ctx.Err(); err != nil {
		return Session{}, err
	}
	if req.SessionID == "" {
		return Session{}, errors.New("session id is required")
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.failNextCreateOrResume {
		f.failNextCreateOrResume = false
		return Session{}, ErrUnavailable
	}

	if existing, ok := f.sessions[req.SessionID]; ok {
		if existing.shutdown {
			return Session{}, fmt.Errorf("session %q is shut down", req.SessionID)
		}
		if req.AgentID != existing.session.AgentID {
			return Session{}, fmt.Errorf("session %q conflict: agent id mismatch", req.SessionID)
		}
		if req.WorkspaceMode != existing.session.WorkspaceMode {
			return Session{}, fmt.Errorf("session %q conflict: workspace mode mismatch", req.SessionID)
		}
		if req.WorkspacePath != existing.session.WorkspacePath {
			return Session{}, fmt.Errorf("session %q conflict: workspace path mismatch", req.SessionID)
		}
		return existing.session, nil
	}

	if req.AgentID == "" {
		return Session{}, errors.New("agent id is required")
	}
	if !isValidWorkspaceMode(req.WorkspaceMode) {
		return Session{}, errors.New("workspace mode must be ephemeral or bind")
	}
	if req.WorkspacePath == "" {
		return Session{}, errors.New("workspace path is required")
	}

	session := Session{
		ID:            req.SessionID,
		AgentID:       req.AgentID,
		WorkspaceMode: req.WorkspaceMode,
		WorkspacePath: req.WorkspacePath,
	}
	f.sessions[req.SessionID] = &fakeSession{
		session: session,
	}

	return session, nil
}

func (f *FakeAdapter) SendUserMessage(ctx context.Context, req SendUserMessageRequest) (EventStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req.SessionID == "" {
		return nil, errors.New("session id is required")
	}
	if req.TaskID == "" {
		return nil, errors.New("task id is required")
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.failNextSendUserMessage {
		f.failNextSendUserMessage = false
		return nil, ErrUnavailable
	}

	session, ok := f.sessions[req.SessionID]
	if !ok {
		return nil, fmt.Errorf("unknown session %q", req.SessionID)
	}
	if session.shutdown {
		return nil, fmt.Errorf("session %q is shut down", req.SessionID)
	}

	taskID := req.TaskID
	session.activeTaskID = taskID
	session.interruptRequested = false

	failAfterFirst := f.failNextStreamAfterFirst
	f.failNextStreamAfterFirst = false

	return &fakeEventStream{
		adapter:   f,
		sessionID: req.SessionID,
		taskID:    taskID,
		events: []eventBlueprint{
			{Type: EventTypeTaskStarted, Payload: taskStartedPayload{Message: req.Message}},
			{Type: EventTypeTaskOutput, Payload: taskOutputPayload{Content: "ack: " + req.Message}},
			{Type: EventTypeTaskCompleted, Payload: taskCompletedPayload{Result: "completed"}},
		},
		failAfterFirst: failAfterFirst,
	}, nil
}

func (f *FakeAdapter) InterruptTask(ctx context.Context, req InterruptTaskRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if req.SessionID == "" {
		return errors.New("session id is required")
	}
	if req.TaskID == "" {
		return errors.New("task id is required")
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	session, ok := f.sessions[req.SessionID]
	if !ok {
		return fmt.Errorf("unknown session %q", req.SessionID)
	}
	if session.shutdown {
		return fmt.Errorf("session %q is shut down", req.SessionID)
	}
	if session.activeTaskID != req.TaskID {
		return fmt.Errorf("session %q has no active task %q", req.SessionID, req.TaskID)
	}
	session.interruptRequested = true

	return nil
}

func (f *FakeAdapter) ShutdownSession(ctx context.Context, req ShutdownSessionRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if req.SessionID == "" {
		return errors.New("session id is required")
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	session, ok := f.sessions[req.SessionID]
	if !ok {
		return fmt.Errorf("unknown session %q", req.SessionID)
	}
	session.shutdown = true

	return nil
}

func (f *FakeAdapter) newEventLocked(session *fakeSession, taskID *string, typ EventType, payload any) Event {
	session.nextSequenceNo++
	f.nextEvent++

	data, _ := json.Marshal(payload)

	return Event{
		ID:         fmt.Sprintf("event-%04d", f.nextEvent),
		SessionID:  session.session.ID,
		TaskID:     taskID,
		SequenceNo: session.nextSequenceNo,
		Type:       typ,
		Payload:    data,
		CreatedAt:  f.baseTime.Add(time.Duration(session.nextSequenceNo-1) * time.Second),
	}
}

func (s *fakeEventStream) Recv(ctx context.Context) (Event, error) {
	if err := ctx.Err(); err != nil {
		return Event{}, err
	}

	s.adapter.mu.Lock()
	defer s.adapter.mu.Unlock()

	if s.closed {
		return Event{}, io.EOF
	}

	session, ok := s.adapter.sessions[s.sessionID]
	if !ok {
		return Event{}, fmt.Errorf("unknown session %q", s.sessionID)
	}
	if session.shutdown {
		s.closed = true
		return Event{}, io.EOF
	}

	if s.failAfterFirst && s.index > 0 && !s.failed {
		s.failed = true
		s.closed = true
		if session.activeTaskID == s.taskID {
			session.activeTaskID = ""
		}
		return Event{}, ErrUnavailable
	}

	if session.interruptRequested && session.activeTaskID == s.taskID {
		session.interruptRequested = false
		session.activeTaskID = ""
		s.closed = true
		s.index = len(s.events)
		event := s.adapter.newEventLocked(session, &s.taskID, EventTypeTaskInterrupted, taskInterruptedPayload{
			Reason: "interrupt requested",
		})
		return event, nil
	}

	if s.index >= len(s.events) {
		s.closed = true
		if session.activeTaskID == s.taskID {
			session.activeTaskID = ""
		}
		return Event{}, io.EOF
	}

	blueprint := s.events[s.index]
	s.index++
	event := s.adapter.newEventLocked(session, &s.taskID, blueprint.Type, blueprint.Payload)
	if s.index >= len(s.events) {
		s.closed = true
		if session.activeTaskID == s.taskID {
			session.activeTaskID = ""
		}
	}
	return event, nil
}

func (s *fakeEventStream) Close() error {
	s.adapter.mu.Lock()
	defer s.adapter.mu.Unlock()

	s.closed = true
	return nil
}

func isValidWorkspaceMode(mode WorkspaceMode) bool {
	switch mode {
	case WorkspaceModeEphemeral, WorkspaceModeBind:
		return true
	default:
		return false
	}
}

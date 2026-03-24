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
	mu        sync.Mutex
	sessions  map[string]*fakeSession
	nextEvent int64
	baseTime  time.Time
}

type fakeSession struct {
	session        Session
	shutdown       bool
	nextSequenceNo int64
}

type fakeEventStream struct {
	mu     sync.Mutex
	events []Event
	index  int
	closed bool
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

func NewFakeAdapter() *FakeAdapter {
	return &FakeAdapter{
		sessions: make(map[string]*fakeSession),
		baseTime: time.Unix(1_700_000_000, 0).UTC(),
	}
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

	if existing, ok := f.sessions[req.SessionID]; ok {
		existing.shutdown = false
		return existing.session, nil
	}

	if req.AgentID == "" {
		return Session{}, errors.New("agent id is required")
	}
	if req.WorkspaceMode == "" {
		return Session{}, errors.New("workspace mode is required")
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

	session, ok := f.sessions[req.SessionID]
	if !ok {
		return nil, fmt.Errorf("unknown session %q", req.SessionID)
	}
	if session.shutdown {
		return nil, fmt.Errorf("session %q is shut down", req.SessionID)
	}

	taskID := req.TaskID
	events := []Event{
		f.newEventLocked(session, &taskID, EventTypeTaskStarted, taskStartedPayload{Message: req.Message}),
		f.newEventLocked(session, &taskID, EventTypeTaskOutput, taskOutputPayload{Content: "ack: " + req.Message}),
		f.newEventLocked(session, &taskID, EventTypeTaskCompleted, taskCompletedPayload{Result: "completed"}),
	}

	return &fakeEventStream{events: events}, nil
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

	if _, ok := f.sessions[req.SessionID]; !ok {
		return fmt.Errorf("unknown session %q", req.SessionID)
	}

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

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return Event{}, io.EOF
	}
	if s.index >= len(s.events) {
		return Event{}, io.EOF
	}

	event := s.events[s.index]
	s.index++
	return event, nil
}

func (s *fakeEventStream) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.closed = true
	return nil
}

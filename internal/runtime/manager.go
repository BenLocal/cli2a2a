package runtime

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

type Runner interface {
	Start(context.Context, StartRequest) (ContainerRef, error)
	Stop(context.Context, string) error
}

type Manager struct {
	mu       sync.Mutex
	runner   Runner
	sessions map[string]*managedSession
}

type managedSession struct {
	session   Session
	container ContainerRef
	adapter   *ContainerAdapter
	shutdown  bool
}

func NewManager(runner Runner) *Manager {
	return &Manager{
		runner:   runner,
		sessions: make(map[string]*managedSession),
	}
}

func (m *Manager) Start(ctx context.Context, req CreateOrResumeSessionRequest) (Session, error) {
	if err := ctx.Err(); err != nil {
		return Session{}, err
	}
	if err := validateSessionRequest(req); err != nil {
		return Session{}, err
	}
	if m == nil {
		return Session{}, errors.New("runtime manager is nil")
	}
	if m.runner == nil {
		return Session{}, errors.New("docker runner is required")
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if existing, ok := m.sessions[req.SessionID]; ok {
		if existing.shutdown {
			return Session{}, fmt.Errorf("session %q is shut down", req.SessionID)
		}
		if existing.session.AgentID != req.AgentID {
			return Session{}, fmt.Errorf("session %q conflict: agent id mismatch", req.SessionID)
		}
		if existing.session.WorkspaceMode != req.WorkspaceMode {
			return Session{}, fmt.Errorf("session %q conflict: workspace mode mismatch", req.SessionID)
		}
		if existing.session.WorkspacePath != req.WorkspacePath {
			return Session{}, fmt.Errorf("session %q conflict: workspace path mismatch", req.SessionID)
		}
		return existing.session, nil
	}

	containerRef, err := m.runner.Start(ctx, StartRequest{
		SessionID:     req.SessionID,
		AgentID:       req.AgentID,
		WorkspaceMode: req.WorkspaceMode,
		WorkspacePath: req.WorkspacePath,
	})
	if err != nil {
		return Session{}, err
	}

	adapter := NewContainerAdapter(containerRef.BaseURL)
	session, err := adapter.CreateOrResumeSession(ctx, req)
	if err != nil {
		_ = m.runner.Stop(context.Background(), containerRef.ID)
		if errors.Is(err, ErrUnavailable) {
			return Session{}, err
		}
		return Session{}, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}

	m.sessions[req.SessionID] = &managedSession{
		session:   session,
		container: containerRef,
		adapter:   adapter,
	}

	return session, nil
}

func (m *Manager) Stop(ctx context.Context, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if sessionID == "" {
		return errors.New("session id is required")
	}
	if m == nil {
		return errors.New("runtime manager is nil")
	}

	m.mu.Lock()
	session, ok := m.sessions[sessionID]
	if !ok {
		m.mu.Unlock()
		return nil
	}
	if session.shutdown {
		m.mu.Unlock()
		return nil
	}
	adapter := session.adapter
	containerID := session.container.ID
	m.mu.Unlock()

	var stopErr error
	if adapter != nil {
		if err := adapter.ShutdownSession(ctx, ShutdownSessionRequest{SessionID: sessionID}); err != nil {
			stopErr = err
		}
	}
	if containerID != "" {
		if err := m.runner.Stop(ctx, containerID); err != nil {
			if stopErr == nil {
				stopErr = err
			} else {
				stopErr = errors.Join(stopErr, err)
			}
		}
	}

	if stopErr == nil {
		m.mu.Lock()
		if session, ok := m.sessions[sessionID]; ok {
			session.shutdown = true
		}
		m.mu.Unlock()
	}

	return stopErr
}

func (m *Manager) CreateOrResumeSession(ctx context.Context, req CreateOrResumeSessionRequest) (Session, error) {
	return m.Start(ctx, req)
}

func (m *Manager) SendUserMessage(ctx context.Context, req SendUserMessageRequest) (EventStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req.SessionID == "" {
		return nil, errors.New("session id is required")
	}
	if req.TaskID == "" {
		return nil, errors.New("task id is required")
	}
	if req.Message == "" {
		return nil, errors.New("message is required")
	}
	if m == nil {
		return nil, errors.New("runtime manager is nil")
	}

	m.mu.Lock()
	session, ok := m.sessions[req.SessionID]
	if !ok {
		m.mu.Unlock()
		return nil, fmt.Errorf("unknown session %q", req.SessionID)
	}
	if session.shutdown {
		m.mu.Unlock()
		return nil, fmt.Errorf("session %q is shut down", req.SessionID)
	}
	adapter := session.adapter
	m.mu.Unlock()

	if adapter == nil {
		return nil, fmt.Errorf("%w: session %q has no adapter", ErrUnavailable, req.SessionID)
	}

	return adapter.SendUserMessage(ctx, req)
}

func (m *Manager) InterruptTask(ctx context.Context, req InterruptTaskRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if req.SessionID == "" {
		return errors.New("session id is required")
	}
	if req.TaskID == "" {
		return errors.New("task id is required")
	}
	if m == nil {
		return errors.New("runtime manager is nil")
	}

	m.mu.Lock()
	session, ok := m.sessions[req.SessionID]
	if !ok {
		m.mu.Unlock()
		return fmt.Errorf("unknown session %q", req.SessionID)
	}
	if session.shutdown {
		m.mu.Unlock()
		return fmt.Errorf("session %q is shut down", req.SessionID)
	}
	adapter := session.adapter
	m.mu.Unlock()

	if adapter == nil {
		return fmt.Errorf("%w: session %q has no adapter", ErrUnavailable, req.SessionID)
	}

	return adapter.InterruptTask(ctx, req)
}

func (m *Manager) ShutdownSession(ctx context.Context, req ShutdownSessionRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if req.SessionID == "" {
		return errors.New("session id is required")
	}
	return m.Stop(ctx, req.SessionID)
}

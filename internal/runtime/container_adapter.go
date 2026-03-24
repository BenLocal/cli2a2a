package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

type ContainerAdapter struct {
	baseURL string
	client  *http.Client
}

func NewContainerAdapter(baseURL string) *ContainerAdapter {
	return &ContainerAdapter{
		baseURL: strings.TrimRight(baseURL, "/"),
		client: &http.Client{
			Timeout: 0,
		},
	}
}

func (a *ContainerAdapter) CreateOrResumeSession(ctx context.Context, req CreateOrResumeSessionRequest) (Session, error) {
	if err := ctx.Err(); err != nil {
		return Session{}, err
	}
	if err := validateSessionRequest(req); err != nil {
		return Session{}, err
	}
	if err := a.ensureHealthy(ctx); err != nil {
		return Session{}, err
	}

	var resp wireSession
	if err := a.postJSON(ctx, "/v1/sessions", wireSessionRequest{
		SessionID:     req.SessionID,
		AgentID:       req.AgentID,
		WorkspaceMode: string(req.WorkspaceMode),
		WorkspacePath: req.WorkspacePath,
	}, &resp); err != nil {
		return Session{}, err
	}

	return resp.toSession(), nil
}

func (a *ContainerAdapter) SendUserMessage(ctx context.Context, req SendUserMessageRequest) (EventStream, error) {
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

	body, err := json.Marshal(wireSendTaskRequest{
		TaskID:  req.TaskID,
		Message: req.Message,
	})
	if err != nil {
		return nil, err
	}

	url := fmt.Sprintf("/v1/sessions/%s/tasks", req.SessionID)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, a.baseURL+url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := a.client.Do(httpReq)
	if err != nil {
		return nil, unavailableError("send user message", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, a.streamErrorFromResponse("send user message", resp)
	}

	return &httpEventStream{
		body:    resp.Body,
		decoder: json.NewDecoder(resp.Body),
	}, nil
}

func (a *ContainerAdapter) InterruptTask(ctx context.Context, req InterruptTaskRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if req.SessionID == "" {
		return errors.New("session id is required")
	}
	if req.TaskID == "" {
		return errors.New("task id is required")
	}

	return a.postNoBody(ctx, fmt.Sprintf("/v1/sessions/%s/tasks/%s/interrupt", req.SessionID, req.TaskID))
}

func (a *ContainerAdapter) ShutdownSession(ctx context.Context, req ShutdownSessionRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if req.SessionID == "" {
		return errors.New("session id is required")
	}

	return a.postNoBody(ctx, fmt.Sprintf("/v1/sessions/%s/shutdown", req.SessionID))
}

func (a *ContainerAdapter) ensureHealthy(ctx context.Context) error {
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	var lastErr error
	for {
		if err := a.healthCheck(ctx); err == nil {
			return nil
		} else {
			lastErr = err
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return unavailableError("runtime health check", lastErr)
		case <-ticker.C:
		}
	}
}

func (a *ContainerAdapter) healthCheck(ctx context.Context) error {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, a.baseURL+"/healthz", nil)
	if err != nil {
		return err
	}

	resp, err := a.client.Do(httpReq)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected health status: %s", resp.Status)
	}

	return nil
}

func (a *ContainerAdapter) postJSON(ctx context.Context, path string, payload any, out any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, a.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := a.client.Do(httpReq)
	if err != nil {
		return unavailableError(path, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return a.errorFromResponse(path, resp)
	}

	if out == nil {
		return nil
	}

	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return unavailableError(path, err)
	}

	return nil
}

func (a *ContainerAdapter) postNoBody(ctx context.Context, path string) error {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, a.baseURL+path, nil)
	if err != nil {
		return err
	}

	resp, err := a.client.Do(httpReq)
	if err != nil {
		return unavailableError(path, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return a.errorFromResponse(path, resp)
	}

	return nil
}

func (a *ContainerAdapter) errorFromResponse(path string, resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	msg := strings.TrimSpace(string(body))
	if msg == "" {
		msg = resp.Status
	}
	return unavailableError(path, errors.New(msg))
}

func (a *ContainerAdapter) streamErrorFromResponse(path string, resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	msg := strings.TrimSpace(string(body))
	if msg == "" {
		msg = resp.Status
	}
	return unavailableError(path, errors.New(msg))
}

func unavailableError(op string, err error) error {
	if err == nil {
		return fmt.Errorf("%w: %s", ErrUnavailable, op)
	}
	return fmt.Errorf("%w: %s: %v", ErrUnavailable, op, err)
}

type wireSessionRequest struct {
	SessionID     string `json:"session_id"`
	AgentID       string `json:"agent_id"`
	WorkspaceMode string `json:"workspace_mode"`
	WorkspacePath string `json:"workspace_path"`
}

type wireSendTaskRequest struct {
	TaskID  string `json:"task_id"`
	Message string `json:"message"`
}

type wireSession struct {
	ID            string `json:"id"`
	AgentID       string `json:"agent_id"`
	WorkspaceMode string `json:"workspace_mode"`
	WorkspacePath string `json:"workspace_path"`
}

func (s wireSession) toSession() Session {
	return Session{
		ID:            s.ID,
		AgentID:       s.AgentID,
		WorkspaceMode: WorkspaceMode(s.WorkspaceMode),
		WorkspacePath: s.WorkspacePath,
	}
}

func validateSessionRequest(req CreateOrResumeSessionRequest) error {
	if req.SessionID == "" {
		return errors.New("session id is required")
	}
	if req.AgentID == "" {
		return errors.New("agent id is required")
	}
	if !isValidWorkspaceMode(req.WorkspaceMode) {
		return fmt.Errorf("unsupported workspace mode: %s", req.WorkspaceMode)
	}
	if req.WorkspacePath == "" {
		return errors.New("workspace path is required")
	}
	return nil
}

type httpEventStream struct {
	body    io.ReadCloser
	decoder *json.Decoder
	once    sync.Once
}

func (s *httpEventStream) Recv(ctx context.Context) (Event, error) {
	if err := ctx.Err(); err != nil {
		return Event{}, err
	}

	stop := context.AfterFunc(ctx, func() {
		_ = s.Close()
	})
	defer stop()

	var wire wireEvent
	if err := s.decoder.Decode(&wire); err != nil {
		if err := ctx.Err(); err != nil {
			return Event{}, err
		}
		if errors.Is(err, io.EOF) {
			_ = s.Close()
			return Event{}, io.EOF
		}
		_ = s.Close()
		return Event{}, unavailableError("read event stream", err)
	}

	return wire.toEvent(), nil
}

func (s *httpEventStream) Close() error {
	var err error
	s.once.Do(func() {
		err = s.body.Close()
	})
	return err
}

type wireEvent struct {
	ID         string          `json:"id"`
	SessionID  string          `json:"session_id"`
	TaskID     *string         `json:"task_id"`
	SequenceNo int64           `json:"sequence_no"`
	Type       EventType       `json:"type"`
	Payload    json.RawMessage `json:"payload"`
	CreatedAt  time.Time       `json:"created_at"`
}

func (e wireEvent) toEvent() Event {
	return Event{
		ID:         e.ID,
		SessionID:  e.SessionID,
		TaskID:     e.TaskID,
		SequenceNo: e.SequenceNo,
		Type:       e.Type,
		Payload:    e.Payload,
		CreatedAt:  e.CreatedAt,
	}
}

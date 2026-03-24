package runtime

import (
	"context"
	"errors"
)

type WorkspaceMode string

const (
	WorkspaceModeEphemeral WorkspaceMode = "ephemeral"
	WorkspaceModeBind      WorkspaceMode = "bind"
)

var ErrUnavailable = errors.New("runtime unavailable")

type Session struct {
	ID            string
	AgentID       string
	WorkspaceMode WorkspaceMode
	WorkspacePath string
}

type CreateOrResumeSessionRequest struct {
	SessionID     string
	AgentID       string
	WorkspaceMode WorkspaceMode
	WorkspacePath string
}

type SendUserMessageRequest struct {
	SessionID string
	TaskID    string
	Message   string
}

type InterruptTaskRequest struct {
	SessionID string
	TaskID    string
}

type ShutdownSessionRequest struct {
	SessionID string
}

type Runtime interface {
	CreateOrResumeSession(context.Context, CreateOrResumeSessionRequest) (Session, error)
	SendUserMessage(context.Context, SendUserMessageRequest) (EventStream, error)
	InterruptTask(context.Context, InterruptTaskRequest) error
	ShutdownSession(context.Context, ShutdownSessionRequest) error
}

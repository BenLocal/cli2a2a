package core

import "time"

type WorkspaceMode string

const (
	WorkspaceModeEphemeral WorkspaceMode = "ephemeral"
	WorkspaceModeBind      WorkspaceMode = "bind"
)

type TaskState string

const (
	TaskPending      TaskState = "pending"
	TaskStarting     TaskState = "starting"
	TaskStreaming    TaskState = "streaming"
	TaskWaitingInput TaskState = "waiting_input"
	TaskCompleted    TaskState = "completed"
	TaskFailed       TaskState = "failed"
	TaskCancelled    TaskState = "cancelled"
	TaskRuntimeLost  TaskState = "runtime_lost"
)

const SessionStatusActive = "active"

type Session struct {
	ID            string
	AgentID       string
	WorkspaceMode WorkspaceMode
	WorkspacePath string
	Status        string
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

type Task struct {
	ID            string
	SessionID     string
	InputPayload  string
	State         TaskState
	StartedAt     *time.Time
	EndedAt       *time.Time
	FailureReason *string
}

type CreateSessionInput struct {
	AgentID       string
	WorkspaceMode WorkspaceMode
	WorkspacePath string
}

type SubmitTaskInput struct {
	SessionID string
	Message   string
}

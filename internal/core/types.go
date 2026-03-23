package core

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

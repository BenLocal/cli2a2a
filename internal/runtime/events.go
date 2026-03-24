package runtime

import (
	"context"
	"encoding/json"
	"time"
)

type EventType string

const (
	EventTypeSessionStarted  EventType = "session.started"
	EventTypeTaskStarted     EventType = "task.started"
	EventTypeTaskOutput      EventType = "task.output"
	EventTypeTaskCompleted   EventType = "task.completed"
	EventTypeTaskInterrupted EventType = "task.interrupted"
	EventTypeSessionShutdown EventType = "session.shutdown"
)

type Event struct {
	ID         string
	SessionID  string
	TaskID     *string
	SequenceNo int64
	Type       EventType
	Payload    json.RawMessage
	CreatedAt  time.Time
}

type EventStream interface {
	Recv(context.Context) (Event, error)
	Close() error
}

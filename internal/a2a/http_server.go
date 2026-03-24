package a2a

import (
	"context"
	"net/http"

	"cli2a2a/internal/core"
	"cli2a2a/internal/runtime"
)

type Service interface {
	CreateSession(context.Context, core.CreateSessionInput) (core.Session, error)
	SubmitTask(context.Context, core.SubmitTaskInput) (TaskStream, error)
	InterruptTask(context.Context, string, string) error
	ListSessionEvents(context.Context, string) ([]runtime.Event, error)
}

type TaskStream interface {
	Recv(context.Context) (runtime.Event, error)
	Close() error
	Task() core.Task
}

type server struct {
	service Service
}

func NewServer(service ...Service) http.Handler {
	var current Service
	if len(service) > 0 {
		current = service[0]
	}

	srv := &server{service: current}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", srv.handleHealthz)
	mux.HandleFunc("POST /agents", srv.handleAgents)
	mux.HandleFunc("POST /sessions", srv.handleCreateSession)
	mux.HandleFunc("POST /sessions/{id}/tasks", srv.handleSubmitTask)
	mux.HandleFunc("GET /sessions/{id}/events", srv.handleSessionEvents)
	mux.HandleFunc("POST /sessions/{id}/tasks/{taskID}/cancel", srv.handleCancelTask)

	return mux
}

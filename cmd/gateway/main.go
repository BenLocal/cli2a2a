package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"cli2a2a/internal/a2a"
	"cli2a2a/internal/config"
	"cli2a2a/internal/core"
	"cli2a2a/internal/runtime"
	"cli2a2a/internal/store/sqlite"
	"cli2a2a/internal/workspace"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	cfg := config.Load()

	db, err := sqlite.Open(defaultDatabaseDSN(cfg.DatabaseDSN))
	if err != nil {
		return fmt.Errorf("open sqlite store: %w", err)
	}
	defer db.Close()

	workspaceRoot, err := filepath.Abs(cfg.WorkspaceRoot)
	if err != nil {
		return fmt.Errorf("resolve workspace root: %w", err)
	}
	if err := os.MkdirAll(workspaceRoot, 0o755); err != nil {
		return fmt.Errorf("create workspace root: %w", err)
	}

	workspaces, err := workspace.NewManager(workspaceRoot)
	if err != nil {
		return fmt.Errorf("prepare workspace manager: %w", err)
	}

	service := core.NewService(core.Deps{
		Sessions:   sqlite.NewSessionRepo(db),
		Tasks:      sqlite.NewTaskRepo(db),
		Events:     sqlite.NewEventRepo(db),
		Runtime:    runtime.NewManager(runtime.NewDockerRunner(cfg.RuntimeImageRef)),
		Workspaces: workspaces,
		Now:        func() time.Time { return time.Now().UTC() },
	})

	srv := &http.Server{
		Addr:    cfg.ListenAddr,
		Handler: a2a.NewServer(gatewayService{service: service}),
	}

	log.Printf("gateway listening on %s", cfg.ListenAddr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}

	return nil
}

func defaultDatabaseDSN(dsn string) string {
	if dsn != "" {
		return dsn
	}
	return "gateway.db"
}

type gatewayService struct {
	service *core.Service
}

func (g gatewayService) CreateSession(ctx context.Context, in core.CreateSessionInput) (core.Session, error) {
	return g.service.CreateSession(ctx, in)
}

func (g gatewayService) SubmitTask(ctx context.Context, in core.SubmitTaskInput) (a2a.TaskStream, error) {
	return g.service.SubmitTask(ctx, in)
}

func (g gatewayService) InterruptTask(ctx context.Context, sessionID, taskID string) error {
	return g.service.InterruptTask(ctx, sessionID, taskID)
}

func (g gatewayService) ListSessionEvents(ctx context.Context, sessionID string) ([]runtime.Event, error) {
	return g.service.ListSessionEvents(ctx, sessionID)
}

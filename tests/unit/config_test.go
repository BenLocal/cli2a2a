package unit_test

import (
	"testing"

	"cli2a2a/internal/config"
)

func TestConfigLoadDefaults(t *testing.T) {
	t.Setenv("LISTEN_ADDR", "")
	t.Setenv("DATABASE_DSN", "")
	t.Setenv("WORKSPACE_ROOT", "")
	t.Setenv("RUNTIME_IMAGE_REF", "")

	cfg := config.Load()

	if cfg.ListenAddr != ":8080" {
		t.Fatalf("expected listen addr :8080, got %q", cfg.ListenAddr)
	}
	if cfg.DatabaseDSN != "gateway.db" {
		t.Fatalf("expected database dsn gateway.db, got %q", cfg.DatabaseDSN)
	}
	if cfg.WorkspaceRoot != ".workspaces" {
		t.Fatalf("expected workspace root .workspaces, got %q", cfg.WorkspaceRoot)
	}
	if cfg.RuntimeImageRef != "cli2a2a-runtime" {
		t.Fatalf("expected runtime image ref cli2a2a-runtime, got %q", cfg.RuntimeImageRef)
	}
}

func TestConfigLoadEnvOverrides(t *testing.T) {
	t.Setenv("LISTEN_ADDR", "127.0.0.1:9090")
	t.Setenv("DATABASE_DSN", "postgres://example")
	t.Setenv("WORKSPACE_ROOT", "/tmp/workspaces")
	t.Setenv("RUNTIME_IMAGE_REF", "example/runtime:latest")

	cfg := config.Load()

	if cfg.ListenAddr != "127.0.0.1:9090" {
		t.Fatalf("expected overridden listen addr, got %q", cfg.ListenAddr)
	}
	if cfg.DatabaseDSN != "postgres://example" {
		t.Fatalf("expected overridden database dsn, got %q", cfg.DatabaseDSN)
	}
	if cfg.WorkspaceRoot != "/tmp/workspaces" {
		t.Fatalf("expected overridden workspace root, got %q", cfg.WorkspaceRoot)
	}
	if cfg.RuntimeImageRef != "example/runtime:latest" {
		t.Fatalf("expected overridden runtime image ref, got %q", cfg.RuntimeImageRef)
	}
}

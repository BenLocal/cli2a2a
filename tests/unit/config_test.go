package unit_test

import (
	"testing"

	"cli2a2a/internal/config"
)

func TestConfigLoadDefaults(t *testing.T) {
	t.Setenv("LISTEN_ADDR", "")
	t.Setenv("DATABASE_DSN", "")

	cfg := config.Load()

	if cfg.ListenAddr != ":8080" {
		t.Fatalf("expected listen addr :8080, got %q", cfg.ListenAddr)
	}
	if cfg.DatabaseDSN != "" {
		t.Fatalf("expected empty database dsn, got %q", cfg.DatabaseDSN)
	}
}

func TestConfigLoadEnvOverrides(t *testing.T) {
	t.Setenv("LISTEN_ADDR", "127.0.0.1:9090")
	t.Setenv("DATABASE_DSN", "postgres://example")

	cfg := config.Load()

	if cfg.ListenAddr != "127.0.0.1:9090" {
		t.Fatalf("expected overridden listen addr, got %q", cfg.ListenAddr)
	}
	if cfg.DatabaseDSN != "postgres://example" {
		t.Fatalf("expected overridden database dsn, got %q", cfg.DatabaseDSN)
	}
}

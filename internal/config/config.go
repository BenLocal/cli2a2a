package config

import "os"

type Config struct {
	ListenAddr      string
	DatabaseDSN     string
	WorkspaceRoot   string
	RuntimeImageRef string
}

func Load() Config {
	cfg := Config{
		ListenAddr:      ":8080",
		DatabaseDSN:     "gateway.db",
		WorkspaceRoot:   ".workspaces",
		RuntimeImageRef: "cli2a2a-runtime",
	}

	if v := os.Getenv("LISTEN_ADDR"); v != "" {
		cfg.ListenAddr = v
	}

	if v := os.Getenv("DATABASE_DSN"); v != "" {
		cfg.DatabaseDSN = v
	}

	if v := os.Getenv("WORKSPACE_ROOT"); v != "" {
		cfg.WorkspaceRoot = v
	}

	if v := os.Getenv("RUNTIME_IMAGE_REF"); v != "" {
		cfg.RuntimeImageRef = v
	}

	return cfg
}

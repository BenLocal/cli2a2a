package config

import "os"

type Config struct {
	ListenAddr  string
	DatabaseDSN string
}

func Load() Config {
	cfg := Config{
		ListenAddr:  ":8080",
		DatabaseDSN: "file:gateway.db?cache=shared&_foreign_keys=on",
	}

	if v := os.Getenv("LISTEN_ADDR"); v != "" {
		cfg.ListenAddr = v
	}

	if v := os.Getenv("DATABASE_DSN"); v != "" {
		cfg.DatabaseDSN = v
	}

	return cfg
}

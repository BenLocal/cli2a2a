package main

import (
	"log"
	"net/http"

	"cli2a2a/internal/a2a"
	"cli2a2a/internal/config"
)

func main() {
	cfg := config.Load()

	srv := &http.Server{
		Addr:    cfg.ListenAddr,
		Handler: a2a.NewServer(nil),
	}

	log.Fatal(srv.ListenAndServe())
}

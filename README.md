# Codex A2A Gateway

Minimal Go bootstrap for a single-node A2A gateway.

## Run Tests

```bash
go test ./...
```

## Start the Gateway

```bash
go run ./cmd/gateway
```

Environment variables:

- `LISTEN_ADDR` defaults to `:8080`
- `DATABASE_DSN` defaults to `gateway.db` in the current working directory
- `WORKSPACE_ROOT` defaults to `./.workspaces`
- `RUNTIME_IMAGE_REF` defaults to `cli2a2a-runtime`

## Docker Runtime Image

The gateway uses a Docker-backed runtime when you create sessions. Build the local image before exercising that path:

```bash
docker build -f Dockerfile.gateway -t cli2a2a-runtime .
```

The e2e suite in `tests/e2e` requires Docker to be available. If the daemon is missing or unavailable, those tests skip.

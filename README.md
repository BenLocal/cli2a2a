# cli2a2a

`cli2a2a` is a single-node Go gateway that exposes a Codex-like programming agent over a minimal A2A-style HTTP surface.

The gateway:

- persists authoritative session, task, and event state in SQLite
- prepares isolated workspaces for sessions
- routes execution to a Docker-backed runtime
- streams task output back through a thin HTTP layer

## Status

The current implementation is an MVP with:

- SQLite-backed session/task/event persistence
- ephemeral and bind-mounted workspace modes
- a fake runtime for integration testing
- a Docker-backed runtime path with a lightweight test app-server
- minimal HTTP endpoints for session creation, task submission, event replay, cancel, and health

It does not include:

- authentication or authorization
- multi-node scheduling
- management UI
- production-grade container orchestration

## Repository Layout

- [`cmd/gateway/main.go`](/root/workspace/master/cli2a2a/cmd/gateway/main.go): runnable gateway entrypoint
- [`internal/a2a`](/root/workspace/master/cli2a2a/internal/a2a): HTTP handlers and SSE helpers
- [`internal/core`](/root/workspace/master/cli2a2a/internal/core): orchestration service and task/session types
- [`internal/runtime`](/root/workspace/master/cli2a2a/internal/runtime): runtime contract, fake runtime, Docker runner, container adapter
- [`internal/store/sqlite`](/root/workspace/master/cli2a2a/internal/store/sqlite): SQLite schema and repositories
- [`internal/workspace`](/root/workspace/master/cli2a2a/internal/workspace): workspace preparation and validation
- [`docker/runtime`](/root/workspace/master/cli2a2a/docker/runtime): runtime image notes and app-server contract
- [`tests/unit`](/root/workspace/master/cli2a2a/tests/unit): unit tests
- [`tests/integration`](/root/workspace/master/cli2a2a/tests/integration): integration tests
- [`tests/e2e`](/root/workspace/master/cli2a2a/tests/e2e): Docker-backed end-to-end tests

## Requirements

- Go 1.22+
- Docker, if you want to use the Docker-backed runtime or run the e2e path

## Configuration

The gateway reads these environment variables:

- `LISTEN_ADDR`: HTTP listen address, default `:8080`
- `DATABASE_DSN`: SQLite database path/DSN, default `gateway.db`
- `WORKSPACE_ROOT`: local workspace root, default `.workspaces`
- `RUNTIME_IMAGE_REF`: Docker image used for runtime sessions, default `cli2a2a-runtime`

## Quick Start

Run tests:

```bash
go test ./...
```

Build the local runtime image:

```bash
docker build -f Dockerfile.gateway -t cli2a2a-runtime .
```

Start the gateway:

```bash
go run ./cmd/gateway
```

With explicit local paths:

```bash
LISTEN_ADDR=127.0.0.1:8080 \
DATABASE_DSN=./gateway.db \
WORKSPACE_ROOT=./.workspaces \
RUNTIME_IMAGE_REF=cli2a2a-runtime \
go run ./cmd/gateway
```

Health check:

```bash
curl -i http://127.0.0.1:8080/healthz
```

## Minimal HTTP Surface

The current HTTP layer exposes:

- `GET /healthz`
- `POST /agents`
- `POST /sessions`
- `POST /sessions/{id}/tasks`
- `GET /sessions/{id}/events`
- `POST /sessions/{id}/tasks/{taskID}/cancel`

Example session creation:

```bash
curl -sS -X POST http://127.0.0.1:8080/sessions \
  -H 'Content-Type: application/json' \
  -d '{"agent_id":"codex-agent","workspace_mode":"ephemeral"}'
```

Example task submission:

```bash
curl -sS -X POST http://127.0.0.1:8080/sessions/<session-id>/tasks \
  -H 'Content-Type: application/json' \
  -d '{"message":"inspect the workspace"}'
```

Replay persisted events as SSE:

```bash
curl -N http://127.0.0.1:8080/sessions/<session-id>/events
```

## Docker Runtime

The Docker-backed runtime is intentionally small. The gateway starts a container, handshakes with a lightweight app-server, then streams NDJSON events back through the runtime adapter.

See:

- [`docker/runtime/README.md`](/root/workspace/master/cli2a2a/docker/runtime/README.md)
- [`docker/runtime/app-server-contract.md`](/root/workspace/master/cli2a2a/docker/runtime/app-server-contract.md)

If Docker is unavailable, the Docker e2e tests skip cleanly. The gateway process itself can still start, but creating a Docker-backed session will fail until the runtime image exists and the daemon is reachable.

## Testing

Run the full suite:

```bash
go test ./...
```

Run only unit tests:

```bash
go test ./tests/unit/...
```

Run only integration tests:

```bash
go test ./tests/integration/...
```

Run Docker e2e tests:

```bash
go test ./tests/e2e -v
```

## Notes

- SQLite is the source of truth for session, task, and event history.
- Workspace preparation is defensive: invalid roots, traversal attempts, and symlink escape cases are rejected.
- The Docker runtime image in [`Dockerfile.gateway`](/root/workspace/master/cli2a2a/Dockerfile.gateway) is a lightweight test/runtime scaffold, not a hardened production image.

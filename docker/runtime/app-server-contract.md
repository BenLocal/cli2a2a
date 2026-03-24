# App Server Contract

This document defines the minimal control surface implemented by the runtime image built from `Dockerfile.gateway`.

The contract is intentionally small:

- one health check
- one session handshake
- one streaming task endpoint
- one interrupt endpoint
- one shutdown endpoint

## Transport

All endpoints are plain HTTP on port `8080`.

## Health Check

`GET /healthz`

Response:

- `200 OK`
- JSON body: `{"status":"ok","ready":true}`

## Session Handshake

`POST /v1/sessions`

Request JSON:

```json
{
  "session_id": "session-1",
  "agent_id": "agent-1",
  "workspace_mode": "ephemeral",
  "workspace_path": "/tmp/workspace"
}
```

Response JSON:

```json
{
  "id": "session-1",
  "agent_id": "agent-1",
  "workspace_mode": "ephemeral",
  "workspace_path": "/tmp/workspace"
}
```

Behavior:

- Creating the same session twice with the same values is idempotent.
- Conflicting values return `409 Conflict`.
- `workspace_mode` must be `ephemeral` or `bind`.

## Task Streaming

`POST /v1/sessions/{session_id}/tasks`

Request JSON:

```json
{
  "task_id": "task-1",
  "message": "hello world"
}
```

Response:

- `200 OK`
- `Content-Type: application/x-ndjson`
- One JSON event object per line

Event schema:

```json
{
  "id": "event-0001",
  "session_id": "session-1",
  "task_id": "task-1",
  "sequence_no": 1,
  "type": "task.started",
  "payload": {
    "message": "hello world"
  },
  "created_at": "2026-03-24T00:00:00Z"
}
```

The runtime image emits this sequence for the default happy path:

1. `task.started`
2. `task.output`
3. `task.completed`

The `payload` object is event-specific:

- `task.started`: `{"message": "..."}`
- `task.output`: `{"content": "..."}`
- `task.completed`: `{"result":"completed"}`
- `task.interrupted`: `{"reason":"interrupt requested"}`

`created_at` is an RFC3339 UTC timestamp.

## Interrupt

`POST /v1/sessions/{session_id}/tasks/{task_id}/interrupt`

Response:

- `204 No Content`

The runtime image treats interrupt as best-effort. If the task is still streaming, it emits `task.interrupted` and stops the sequence early.

## Shutdown

`POST /v1/sessions/{session_id}/shutdown`

Response:

- `204 No Content`

After shutdown, the session refuses new work.

## Gateway Expectations

The gateway adapter in `internal/runtime/container_adapter.go` assumes:

- `POST /v1/sessions` is the handshake
- task responses are newline-delimited JSON objects
- non-2xx responses indicate the runtime is unavailable for gateway purposes

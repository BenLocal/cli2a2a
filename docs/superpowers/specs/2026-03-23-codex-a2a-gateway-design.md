# Codex-like Programming CLI to A2A Gateway Design

## Summary

Build a single-node Go service that exposes a unified A2A-compatible agent endpoint and routes requests to isolated Docker containers running a long-lived Codex app server. The gateway is the system of record: it owns session state, task state, event logs, and container bindings in SQLite. Containers are execution runtimes, not the source of truth.

This MVP supports:

- A single logical agent exposed through A2A
- Session-oriented interactions
- Streaming events
- Two workspace modes: temporary workspace and bind-mounted repository
- SQLite-backed persistence
- Docker-based runtime isolation

This MVP explicitly does not include:

- Authentication or authorization
- Multi-node scheduling
- A separate management API or Web UI
- Container pools or prewarming
- Complex routing across multiple agent types

## Goals

- Provide one stable A2A-facing endpoint for a Codex-like programming agent
- Isolate each runtime in its own Docker container
- Persist authoritative session and task state outside containers
- Support reconnectable streaming interactions
- Allow both ephemeral workspaces and real repository mounts

## Non-Goals

- Full agent platform control plane
- Multi-tenant security model
- Horizontal scaling
- Automatic repository cloning and credential management
- Rich human-facing console features

## Architecture

The system is split into five layers:

1. `A2A Gateway`
   Accepts A2A requests, manages sessions and tasks, streams events, and maps external protocol calls to internal runtime operations.
2. `Session Store`
   Persists authoritative state in SQLite.
3. `Runtime Manager`
   Creates, reuses, and recreates containers for sessions.
4. `Workspace Manager`
   Prepares either temporary workspaces or bind-mounted repository workspaces.
5. `Container Adapter`
   Communicates with a long-lived app server running inside the target container.

The container runs a Codex-specific app server that maintains long-lived agent runtime state and exposes a richer control API than a one-shot CLI execution path. The gateway remains authoritative for session metadata and task/event history.

## Key Design Decision

### Authority Model

Gateway state is authoritative.

That means:

- Session metadata is stored in SQLite
- Task lifecycle is tracked in SQLite
- Event logs are appended in SQLite
- Container bindings are recorded in SQLite
- The runtime inside a container may keep working memory, but that memory is not the system of record

This choice keeps recovery, replay, and future runtime replacement manageable.

## Components

### A2A Gateway

Responsibilities:

- Expose the logical agent via A2A
- Create and resume sessions
- Accept user messages or task requests
- Stream normalized events to clients
- Support cancellation
- Replay historical events on reconnect

The gateway is the only externally visible service in the MVP.

### Session Store

Use SQLite to persist:

- `agents`: logical agent definitions
- `sessions`: A2A session records and runtime bindings
- `tasks`: per-turn execution records
- `events`: append-only event log for replay and observability
- `artifacts`: references to outputs such as final text, patches, and generated files
- `containers`: runtime container records and lifecycle metadata

SQLite is sufficient for this MVP because deployment is single-node and write volume is bounded.

### Runtime Manager

Responsibilities:

- Resolve which container serves a given session
- Create a new container when none exists
- Reuse a healthy container when possible
- Mark runtimes unhealthy on failure
- Recreate runtimes when recovery policy allows it

### Workspace Manager

Responsibilities:

- Create isolated temporary workspaces
- Validate and bind-mount repository directories from the host
- Attach workspace metadata to sessions and tasks
- Apply cleanup policy for temporary workspaces

Supported workspace modes:

- `ephemeral`: a per-session or per-task temporary directory
- `bind`: a host repository directory mounted into the container

### Container Adapter

Responsibilities:

- Establish a control connection to the app server in the container
- Translate gateway commands into runtime API calls
- Subscribe to runtime event streams
- Normalize runtime-specific errors

Expected minimal runtime control surface:

- `CreateOrResumeSession`
- `SendUserMessage`
- `StreamEvents`
- `InterruptTask`
- `SnapshotState`
- `ShutdownSession`

### Codex App Server

The container runs a long-lived Codex app server rather than directly exposing `codex exec` as the primary integration point.

Reasons:

- Long-lived agent runtime state is required
- The runtime must expose richer remote control than a one-shot CLI process
- The gateway needs a stable internal control contract

The app server may internally call `codex exec` or other Codex primitives, but that choice is hidden behind the container adapter boundary.

## Data Model

### `sessions`

Suggested fields:

- `id`
- `agent_id`
- `workspace_mode`
- `workspace_path`
- `container_id`
- `status`
- `created_at`
- `updated_at`

### `tasks`

Suggested fields:

- `id`
- `session_id`
- `input_payload`
- `status`
- `started_at`
- `ended_at`
- `failure_reason`

### `events`

Suggested fields:

- `id`
- `session_id`
- `task_id`
- `sequence_no`
- `event_type`
- `payload`
- `created_at`

`sequence_no` must be monotonic within a session so replay is deterministic.

### `containers`

Suggested fields:

- `id`
- `session_id`
- `docker_container_id`
- `image_ref`
- `runtime_status`
- `mounted_workspace`
- `created_at`
- `last_seen_at`

### `artifacts`

Suggested fields:

- `id`
- `task_id`
- `artifact_type`
- `location`
- `metadata`
- `created_at`

## Request Flow

### New Session

1. Client requests a logical agent through A2A.
2. Gateway creates a session record in SQLite.
3. Workspace Manager prepares the selected workspace mode.
4. Runtime Manager creates or attaches a container.
5. Container Adapter establishes a control session with the in-container app server.
6. Gateway returns session identity and begins serving task requests.

### Task Execution

1. Client submits a user message or task for an existing session.
2. Gateway creates a `task` row with status `pending`.
3. Gateway moves the task through `starting` and into `streaming` once runtime events begin.
4. Container Adapter sends the request to the app server.
5. Runtime emits events.
6. Gateway appends each event to SQLite and forwards it to the client.
7. On completion, cancellation, or failure, Gateway writes terminal task state and artifact references.

### Reconnect

1. Client reconnects to an existing session.
2. Gateway replays historical events from SQLite.
3. If the runtime is still healthy, Gateway resumes live streaming from the container.
4. If the runtime is unavailable, Gateway still serves recorded history and reports degraded runtime state.

## Task State Machine

Minimum task states:

- `pending`
- `starting`
- `streaming`
- `waiting_input`
- `completed`
- `failed`
- `cancelled`
- `runtime_lost`

This state machine is intentionally runtime-agnostic so A2A clients do not need to understand Codex internals.

## Error Handling

Errors are handled at separate layers.

### Protocol Errors

Examples:

- invalid request payload
- unknown session
- illegal task transition

These are generated by the gateway and returned immediately.

### Runtime Errors

Examples:

- container launch failure
- image unavailable
- bind mount permission failure
- app server handshake failure

These are emitted as system-level runtime failures and persisted as task/session events.

### Execution Errors

Examples:

- Codex task failure
- tool invocation failure
- timeout
- explicit interrupt

These are emitted by the runtime and normalized by the gateway.

### Persistence Errors

SQLite write failures are critical because the gateway is the source of truth. In this case, the system should stop accepting new work rather than continue in a partially untracked state.

## Protocol Mapping

The MVP maps A2A interactions into a reduced internal contract.

Supported capabilities:

- agent discovery
- session create/resume
- task submit
- event stream subscription
- task cancellation
- event replay on reconnect

Deferred capabilities:

- multiple public agents with routing policy
- advanced management APIs
- authentication
- cross-node dispatch
- runtime pools

## Testing Strategy

### Unit Tests

Cover:

- task state transitions
- SQLite repositories
- event normalization
- workspace selection and validation

### Contract Tests

Test the Gateway against a fake runtime implementing the container app server contract. This prevents the gateway from depending directly on Codex-specific behavior.

### Integration Tests

Run SQLite plus a fake or lightweight app server container to validate:

- session creation
- runtime handshake
- event streaming
- cancellation
- reconnect replay
- runtime loss handling

### End-to-End Tests

Run a real path:

- A2A client
- Go gateway
- Docker runtime
- in-container app server

At minimum, validate both workspace modes:

- temporary workspace
- bind-mounted repository workspace

## Acceptance Criteria

The MVP is considered complete when all of the following are true:

1. A client can create a session and choose either temporary or bind-mounted workspace mode.
2. The gateway can create or reuse a Docker container and complete a control handshake with the in-container app server.
3. A client can submit a task and receive streaming events in real time.
4. A reconnecting client can replay history from SQLite and continue receiving subsequent live events.
5. If the container exits unexpectedly, the gateway records an explicit degraded or lost-runtime state instead of silently dropping session state.

## Implementation Notes

To keep the MVP tractable:

- Start with one logical agent type
- Keep the runtime control contract small and explicit
- Treat event persistence as mandatory, not optional
- Defer control-plane features until the single-node execution path is stable

## Open Questions for Future Phases

- Whether to persist container-side snapshots for deeper runtime recovery
- Whether to support multiple runtime implementations behind the same gateway
- How to add authentication without changing the A2A-facing core too much
- How to evolve from single-node SQLite to a distributed state backend

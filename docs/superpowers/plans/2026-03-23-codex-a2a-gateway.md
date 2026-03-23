# Codex A2A Gateway Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a single-node Go service that exposes one A2A-compatible programming agent, persists authoritative session/task/event state in SQLite, and dispatches work to isolated Docker containers running a long-lived Codex app server.

**Architecture:** The implementation starts with a thin A2A HTTP server, a SQLite-backed state layer, and a runtime contract defined behind a container adapter. Docker and the in-container app server are integrated behind interfaces so the gateway can be developed and tested with fake runtimes first, then validated end-to-end with a real container path.

**Tech Stack:** Go, `net/http`, SQLite, Docker Engine API or Docker CLI wrapper, JSON streaming/SSE, Go testing package

---

## Planned File Structure

### Create

- `go.mod`
- `cmd/gateway/main.go`
- `internal/config/config.go`
- `internal/a2a/http_server.go`
- `internal/a2a/handlers_discovery.go`
- `internal/a2a/handlers_sessions.go`
- `internal/a2a/handlers_tasks.go`
- `internal/a2a/stream.go`
- `internal/core/types.go`
- `internal/core/task_state.go`
- `internal/core/service.go`
- `internal/store/sqlite/db.go`
- `internal/store/sqlite/migrations.go`
- `internal/store/sqlite/session_repo.go`
- `internal/store/sqlite/task_repo.go`
- `internal/store/sqlite/event_repo.go`
- `internal/store/sqlite/container_repo.go`
- `internal/workspace/manager.go`
- `internal/runtime/types.go`
- `internal/runtime/adapter_fake.go`
- `internal/runtime/manager.go`
- `internal/runtime/container_adapter.go`
- `internal/runtime/docker_runner.go`
- `internal/runtime/events.go`
- `internal/testutil/fakeruntime/fakeruntime.go`
- `tests/unit/task_state_test.go`
- `tests/unit/workspace_manager_test.go`
- `tests/unit/sqlite_store_test.go`
- `tests/unit/a2a_handlers_test.go`
- `tests/integration/session_stream_test.go`
- `tests/integration/runtime_loss_test.go`
- `tests/e2e/docker_gateway_test.go`
- `Dockerfile.gateway`
- `docker/runtime/README.md`
- `docker/runtime/app-server-contract.md`
- `README.md`

### Responsibility Notes

- `internal/a2a/*` owns the public protocol surface only.
- `internal/core/*` owns orchestration and task/session rules.
- `internal/store/sqlite/*` owns persistence and schema bootstrapping.
- `internal/runtime/*` owns runtime contract, container control, and event translation.
- `internal/workspace/*` owns bind-mode and ephemeral workspace preparation.
- `tests/unit/*` covers pure logic and handlers with fakes.
- `tests/integration/*` covers SQLite plus fake runtime behavior.
- `tests/e2e/*` covers the real Docker path and can be skipped when Docker is unavailable.

## Task 1: Bootstrap the Go Module and Entry Point

**Files:**
- Create: `go.mod`
- Create: `cmd/gateway/main.go`
- Create: `internal/config/config.go`
- Create: `README.md`
- Test: `go test ./...`

- [ ] **Step 1: Write the failing startup smoke test**

```go
// tests/unit/a2a_handlers_test.go
func TestHealthEndpointPlaceholder(t *testing.T) {
    req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
    rr := httptest.NewRecorder()

    handler := NewPlaceholderServer()
    handler.ServeHTTP(rr, req)

    if rr.Code != http.StatusOK {
        t.Fatalf("expected 200, got %d", rr.Code)
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./tests/unit -run TestHealthEndpointPlaceholder -v`
Expected: FAIL with missing module or undefined placeholder server

- [ ] **Step 3: Write the minimal module bootstrap**

```go
// cmd/gateway/main.go
func main() {
    cfg := config.MustLoad()
    srv := http.Server{
        Addr:    cfg.ListenAddr,
        Handler: a2a.NewServer(nil),
    }
    log.Fatal(srv.ListenAndServe())
}
```

- [ ] **Step 4: Add minimal config and README**

```go
// internal/config/config.go
type Config struct {
    ListenAddr string
    DatabaseDSN string
}
```

- [ ] **Step 5: Run tests**

Run: `go test ./...`
Expected: PASS for the placeholder startup path

- [ ] **Step 6: Commit**

```bash
git add go.mod cmd/gateway/main.go internal/config/config.go README.md tests/unit/a2a_handlers_test.go
git commit -m "feat: bootstrap gateway module"
```

## Task 2: Define Core Domain Types and Task State Machine

**Files:**
- Create: `internal/core/types.go`
- Create: `internal/core/task_state.go`
- Test: `tests/unit/task_state_test.go`

- [ ] **Step 1: Write the failing task state tests**

```go
func TestTaskState_AllowsOrderedTransitions(t *testing.T) {
    state := TaskPending
    state = MustTransition(state, TaskStarting)
    state = MustTransition(state, TaskStreaming)
    state = MustTransition(state, TaskCompleted)

    if state != TaskCompleted {
        t.Fatalf("expected completed, got %s", state)
    }
}

func TestTaskState_RejectsInvalidTransition(t *testing.T) {
    if err := ValidateTransition(TaskPending, TaskCompleted); err == nil {
        t.Fatal("expected invalid transition error")
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./tests/unit -run TestTaskState -v`
Expected: FAIL with undefined task state symbols

- [ ] **Step 3: Implement minimal domain types and transitions**

```go
type TaskState string

const (
    TaskPending     TaskState = "pending"
    TaskStarting    TaskState = "starting"
    TaskStreaming   TaskState = "streaming"
    TaskWaitingInput TaskState = "waiting_input"
    TaskCompleted   TaskState = "completed"
    TaskFailed      TaskState = "failed"
    TaskCancelled   TaskState = "cancelled"
    TaskRuntimeLost TaskState = "runtime_lost"
)
```

- [ ] **Step 4: Run tests**

Run: `go test ./tests/unit -run TestTaskState -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add internal/core/types.go internal/core/task_state.go tests/unit/task_state_test.go
git commit -m "feat: define task state model"
```

## Task 3: Build SQLite Schema Bootstrap and Repositories

**Files:**
- Create: `internal/store/sqlite/db.go`
- Create: `internal/store/sqlite/migrations.go`
- Create: `internal/store/sqlite/session_repo.go`
- Create: `internal/store/sqlite/task_repo.go`
- Create: `internal/store/sqlite/event_repo.go`
- Create: `internal/store/sqlite/container_repo.go`
- Test: `tests/unit/sqlite_store_test.go`

- [ ] **Step 1: Write failing repository tests**

```go
func TestSessionRepo_CreateAndLoad(t *testing.T) {
    db := OpenTestDB(t)
    repo := NewSessionRepo(db)

    want := Session{ID: "s1", AgentID: "codex-agent", Status: "active"}
    if err := repo.Create(context.Background(), want); err != nil {
        t.Fatal(err)
    }

    got, err := repo.Get(context.Background(), "s1")
    if err != nil {
        t.Fatal(err)
    }
    if got.ID != want.ID {
        t.Fatalf("expected %s, got %s", want.ID, got.ID)
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./tests/unit -run TestSessionRepo_CreateAndLoad -v`
Expected: FAIL with undefined repository or missing schema

- [ ] **Step 3: Implement migrations and repository methods**

```sql
CREATE TABLE sessions (
    id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL,
    workspace_mode TEXT NOT NULL,
    workspace_path TEXT NOT NULL,
    container_id TEXT,
    status TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
```

- [ ] **Step 4: Add repositories for tasks, events, and containers**

```go
type EventRepo interface {
    Append(ctx context.Context, event Event) error
    ListBySession(ctx context.Context, sessionID string) ([]Event, error)
}
```

- [ ] **Step 5: Run tests**

Run: `go test ./tests/unit -run 'Test(SessionRepo|TaskRepo|EventRepo|ContainerRepo)' -v`
Expected: PASS

- [ ] **Step 6: Commit**

```bash
git add internal/store/sqlite tests/unit/sqlite_store_test.go
git commit -m "feat: add sqlite state store"
```

## Task 4: Implement Workspace Manager for Ephemeral and Bind Modes

**Files:**
- Create: `internal/workspace/manager.go`
- Test: `tests/unit/workspace_manager_test.go`

- [ ] **Step 1: Write failing workspace tests**

```go
func TestPrepareEphemeralWorkspace(t *testing.T) {
    mgr := NewManager(t.TempDir())
    ws, err := mgr.Prepare(context.Background(), WorkspaceRequest{Mode: WorkspaceEphemeral, SessionID: "s1"})
    if err != nil {
        t.Fatal(err)
    }
    if ws.HostPath == "" {
        t.Fatal("expected host path")
    }
}

func TestPrepareBindWorkspaceRejectsMissingPath(t *testing.T) {
    mgr := NewManager(t.TempDir())
    _, err := mgr.Prepare(context.Background(), WorkspaceRequest{Mode: WorkspaceBind, HostPath: "/missing"})
    if err == nil {
        t.Fatal("expected validation error")
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./tests/unit -run TestPrepare -v`
Expected: FAIL with undefined workspace manager

- [ ] **Step 3: Implement minimal workspace preparation**

```go
type WorkspaceMode string

const (
    WorkspaceEphemeral WorkspaceMode = "ephemeral"
    WorkspaceBind      WorkspaceMode = "bind"
)
```

- [ ] **Step 4: Run tests**

Run: `go test ./tests/unit -run TestPrepare -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add internal/workspace/manager.go tests/unit/workspace_manager_test.go
git commit -m "feat: add workspace manager"
```

## Task 5: Define Runtime Contract and Fake Runtime

**Files:**
- Create: `internal/runtime/types.go`
- Create: `internal/runtime/events.go`
- Create: `internal/runtime/adapter_fake.go`
- Create: `internal/testutil/fakeruntime/fakeruntime.go`
- Test: `tests/integration/session_stream_test.go`

- [ ] **Step 1: Write failing runtime contract tests**

```go
func TestFakeRuntime_StreamLifecycle(t *testing.T) {
    rt := fakeruntime.New()
    stream, err := rt.SendUserMessage(context.Background(), SendRequest{
        SessionID: "s1",
        TaskID:    "t1",
        Message:   "hello",
    })
    if err != nil {
        t.Fatal(err)
    }

    events := CollectEvents(stream)
    if len(events) == 0 {
        t.Fatal("expected events")
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./tests/integration -run TestFakeRuntime_StreamLifecycle -v`
Expected: FAIL with undefined runtime types

- [ ] **Step 3: Define the runtime contract**

```go
type Runtime interface {
    CreateOrResumeSession(ctx context.Context, req SessionRequest) error
    SendUserMessage(ctx context.Context, req SendRequest) (<-chan Event, error)
    InterruptTask(ctx context.Context, sessionID, taskID string) error
    ShutdownSession(ctx context.Context, sessionID string) error
}
```

- [ ] **Step 4: Implement fake runtime with deterministic events**

```go
events <- Event{Type: EventStatus, Payload: "starting"}
events <- Event{Type: EventOutputText, Payload: "hello from fake runtime"}
events <- Event{Type: EventStatus, Payload: "completed"}
```

- [ ] **Step 5: Run tests**

Run: `go test ./tests/integration -run TestFakeRuntime_StreamLifecycle -v`
Expected: PASS

- [ ] **Step 6: Commit**

```bash
git add internal/runtime/types.go internal/runtime/events.go internal/runtime/adapter_fake.go internal/testutil/fakeruntime/fakeruntime.go tests/integration/session_stream_test.go
git commit -m "feat: define runtime contract and fake runtime"
```

## Task 6: Implement Core Service Orchestration

**Files:**
- Create: `internal/core/service.go`
- Modify: `internal/core/types.go`
- Test: `tests/integration/session_stream_test.go`
- Test: `tests/integration/runtime_loss_test.go`

- [ ] **Step 1: Write failing service orchestration tests**

```go
func TestService_SubmitTaskPersistsAndStreams(t *testing.T) {
    svc := NewService(newTestDeps(t))

    session, err := svc.CreateSession(context.Background(), CreateSessionInput{
        AgentID: "codex-agent",
        WorkspaceMode: "ephemeral",
    })
    if err != nil {
        t.Fatal(err)
    }

    stream, err := svc.SubmitTask(context.Background(), SubmitTaskInput{
        SessionID: session.ID,
        Message:   "inspect repo",
    })
    if err != nil {
        t.Fatal(err)
    }

    events := CollectEvents(stream)
    if !HasTerminalEvent(events) {
        t.Fatal("expected terminal event")
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./tests/integration -run TestService_ -v`
Expected: FAIL with undefined service methods

- [ ] **Step 3: Implement minimal service layer**

```go
type Service struct {
    sessions SessionRepository
    tasks    TaskRepository
    events   EventRepository
    runtime  runtime.Runtime
    workspaces workspace.Manager
}
```

- [ ] **Step 4: Add runtime-loss handling**

```go
if errors.Is(err, runtime.ErrUnavailable) {
    task.State = TaskRuntimeLost
}
```

- [ ] **Step 5: Run tests**

Run: `go test ./tests/integration -run 'TestService_|TestRuntimeLoss' -v`
Expected: PASS

- [ ] **Step 6: Commit**

```bash
git add internal/core/service.go internal/core/types.go tests/integration/session_stream_test.go tests/integration/runtime_loss_test.go
git commit -m "feat: orchestrate sessions tasks and events"
```

## Task 7: Implement the A2A HTTP Surface

**Files:**
- Create: `internal/a2a/http_server.go`
- Create: `internal/a2a/handlers_discovery.go`
- Create: `internal/a2a/handlers_sessions.go`
- Create: `internal/a2a/handlers_tasks.go`
- Create: `internal/a2a/stream.go`
- Test: `tests/unit/a2a_handlers_test.go`

- [ ] **Step 1: Write failing HTTP handler tests**

```go
func TestCreateSessionHandler(t *testing.T) {
    svc := newFakeService()
    req := httptest.NewRequest(http.MethodPost, "/sessions", strings.NewReader(`{"agent_id":"codex-agent","workspace_mode":"ephemeral"}`))
    rr := httptest.NewRecorder()

    NewServer(svc).ServeHTTP(rr, req)

    if rr.Code != http.StatusCreated {
        t.Fatalf("expected 201, got %d", rr.Code)
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./tests/unit -run 'Test(CreateSessionHandler|SubmitTaskHandler|ReplayEventsHandler)' -v`
Expected: FAIL with undefined handlers

- [ ] **Step 3: Implement minimal endpoints**

```go
POST /agents
POST /sessions
POST /sessions/{id}/tasks
GET  /sessions/{id}/events
POST /sessions/{id}/tasks/{taskID}/cancel
GET  /healthz
```

- [ ] **Step 4: Implement streaming**

```go
func writeEvent(w io.Writer, ev Event) error {
    _, err := fmt.Fprintf(w, "data: %s\n\n", mustJSON(ev))
    return err
}
```

- [ ] **Step 5: Run tests**

Run: `go test ./tests/unit -run 'Test(CreateSessionHandler|SubmitTaskHandler|ReplayEventsHandler|HealthEndpointPlaceholder)' -v`
Expected: PASS

- [ ] **Step 6: Commit**

```bash
git add internal/a2a tests/unit/a2a_handlers_test.go
git commit -m "feat: expose a2a gateway handlers"
```

## Task 8: Add Docker Runner and Container Adapter

**Files:**
- Create: `internal/runtime/manager.go`
- Create: `internal/runtime/container_adapter.go`
- Create: `internal/runtime/docker_runner.go`
- Create: `Dockerfile.gateway`
- Create: `docker/runtime/README.md`
- Create: `docker/runtime/app-server-contract.md`
- Test: `tests/e2e/docker_gateway_test.go`

- [ ] **Step 1: Write failing Docker path test**

```go
func TestDockerRunner_StartsRuntimeAndStreams(t *testing.T) {
    if testing.Short() {
        t.Skip("skipping docker e2e")
    }

    result := RunDockerScenario(t)
    if result.TerminalState != "completed" {
        t.Fatalf("expected completed, got %s", result.TerminalState)
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./tests/e2e -run TestDockerRunner_StartsRuntimeAndStreams -v`
Expected: FAIL with missing Docker integration

- [ ] **Step 3: Implement Docker runtime control**

```go
type DockerRunner struct {
    image string
}

func (r *DockerRunner) Start(ctx context.Context, req StartRequest) (ContainerRef, error)
func (r *DockerRunner) Stop(ctx context.Context, id string) error
```

- [ ] **Step 4: Implement the container adapter handshake**

```go
func (a *ContainerAdapter) CreateOrResumeSession(ctx context.Context, req SessionRequest) error
func (a *ContainerAdapter) SendUserMessage(ctx context.Context, req SendRequest) (<-chan Event, error)
```

- [ ] **Step 5: Run tests**

Run: `go test ./tests/e2e -run TestDockerRunner_StartsRuntimeAndStreams -v`
Expected: PASS when Docker and the runtime image are available

- [ ] **Step 6: Commit**

```bash
git add internal/runtime Dockerfile.gateway docker/runtime tests/e2e/docker_gateway_test.go
git commit -m "feat: add docker-backed runtime adapter"
```

## Task 9: Wire the Real Main Program and Document Local Usage

**Files:**
- Modify: `cmd/gateway/main.go`
- Modify: `README.md`
- Test: `go test ./...`

- [ ] **Step 1: Write the failing smoke run expectation**

```text
Expected startup log:
"gateway listening on :8080"
```

- [ ] **Step 2: Run tests before final wiring**

Run: `go test ./...`
Expected: PASS before final main integration

- [ ] **Step 3: Wire all dependencies**

```go
db := sqlite.MustOpen(cfg.DatabaseDSN)
svc := core.NewService(core.Deps{
    Sessions: store.NewSessionRepo(db),
    Tasks:    store.NewTaskRepo(db),
    Events:   store.NewEventRepo(db),
    Containers: store.NewContainerRepo(db),
    Runtime:  runtime.NewManager(...),
    Workspaces: workspace.NewManager(cfg.WorkspaceRoot),
})
```

- [ ] **Step 4: Document local run and test commands**

```bash
go test ./...
go run ./cmd/gateway
```

- [ ] **Step 5: Run verification**

Run: `go test ./...`
Expected: PASS

- [ ] **Step 6: Commit**

```bash
git add cmd/gateway/main.go README.md
git commit -m "feat: wire runnable gateway"
```

## Task 10: Final Verification Pass

**Files:**
- Modify: `README.md` if commands drifted

- [ ] **Step 1: Run unit and integration tests**

Run: `go test ./tests/unit/... ./tests/integration/... -v`
Expected: PASS

- [ ] **Step 2: Run full suite**

Run: `go test ./...`
Expected: PASS, or `tests/e2e` skipped when Docker is unavailable

- [ ] **Step 3: Run a manual smoke check**

Run: `go run ./cmd/gateway`
Expected: service starts and listens on the configured address

- [ ] **Step 4: Record any environment caveats in README**

```text
Requires Docker daemon for e2e runtime path.
```

- [ ] **Step 5: Commit final cleanup**

```bash
git add README.md
git commit -m "docs: finalize local development guidance"
```

## Execution Notes

- Implement against the fake runtime first; only add Docker after protocol and persistence are stable.
- Keep the in-container app server contract small until a real runtime proves otherwise.
- Avoid introducing authentication, multi-node routing, or management APIs during this plan.
- If A2A wire details from the upstream spec require changes, update handlers and contract tests before touching runtime code.

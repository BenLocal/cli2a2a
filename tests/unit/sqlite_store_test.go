package unit_test

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"cli2a2a/internal/store/sqlite"
)

func TestSQLiteStore_BootstrapsSchema(t *testing.T) {
	db := openSQLiteTestDB(t)
	defer db.Close()

	for _, table := range []string{"sessions", "tasks", "events", "containers"} {
		if !tableExists(t, db, table) {
			t.Fatalf("expected table %q to exist", table)
		}
	}
}

func TestSessionRepo_CreateAndLoad(t *testing.T) {
	db := openSQLiteTestDB(t)
	defer db.Close()

	repo := sqlite.NewSessionRepo(db)
	now := time.Unix(1_700_000_000, 123_000_000).UTC()
	input := sqlite.Session{
		ID:            "session-1",
		AgentID:       "agent-1",
		WorkspaceMode: "workspace",
		WorkspacePath: "/tmp/workspace",
		Status:        "pending",
		CreatedAt:     now,
		UpdatedAt:     now,
	}

	created, err := repo.Create(context.Background(), input)
	if err != nil {
		t.Fatalf("create session: %v", err)
	}
	if created.ID != input.ID {
		t.Fatalf("expected session id %q, got %q", input.ID, created.ID)
	}

	loaded, err := repo.Get(context.Background(), input.ID)
	if err != nil {
		t.Fatalf("get session: %v", err)
	}
	assertSessionEqual(t, input, loaded)
}

func TestSessionRepo_RejectsUnknownContainerBinding(t *testing.T) {
	db := openSQLiteTestDB(t)
	defer db.Close()

	repo := sqlite.NewSessionRepo(db)
	containerID := "missing-container"
	_, err := repo.Create(context.Background(), sqlite.Session{
		ID:            "session-bad-container",
		AgentID:       "agent-1",
		WorkspaceMode: "workspace",
		WorkspacePath: "/tmp/workspace",
		ContainerID:   &containerID,
		Status:        "pending",
		CreatedAt:     time.Unix(1_700_000_010, 0).UTC(),
		UpdatedAt:     time.Unix(1_700_000_010, 0).UTC(),
	})
	if err == nil {
		t.Fatal("expected session creation with unknown container to fail")
	}
}

func TestSessionRepo_RejectsCrossSessionContainerBinding(t *testing.T) {
	db := openSQLiteTestDB(t)
	defer db.Close()

	sessionRepo := sqlite.NewSessionRepo(db)
	containerRepo := sqlite.NewContainerRepo(db)
	sessionA := mustCreateSessionWithID(t, sessionRepo, "session-a")
	sessionB := mustCreateSessionWithID(t, sessionRepo, "session-b")
	container := mustCreateContainerWithID(t, containerRepo, "container-a", sessionA.ID)

	err := sessionRepo.SetContainerID(context.Background(), sessionB.ID, &container.ID)
	if err == nil {
		t.Fatal("expected cross-session container binding to fail")
	}
}

func TestSessionRepo_SetAndClearContainerBinding(t *testing.T) {
	db := openSQLiteTestDB(t)
	defer db.Close()

	sessionRepo := sqlite.NewSessionRepo(db)
	containerRepo := sqlite.NewContainerRepo(db)
	session := mustCreateSessionWithID(t, sessionRepo, "session-bind")
	container := mustCreateContainerWithID(t, containerRepo, "container-bind", session.ID)

	if err := sessionRepo.SetContainerID(context.Background(), session.ID, &container.ID); err != nil {
		t.Fatalf("bind container: %v", err)
	}

	loaded, err := sessionRepo.Get(context.Background(), session.ID)
	if err != nil {
		t.Fatalf("get bound session: %v", err)
	}
	if loaded.ContainerID == nil || *loaded.ContainerID != container.ID {
		t.Fatalf("expected bound container id %q, got %+v", container.ID, loaded.ContainerID)
	}

	if err := sessionRepo.SetContainerID(context.Background(), session.ID, nil); err != nil {
		t.Fatalf("clear container binding: %v", err)
	}

	loaded, err = sessionRepo.Get(context.Background(), session.ID)
	if err != nil {
		t.Fatalf("get cleared session: %v", err)
	}
	if loaded.ContainerID != nil {
		t.Fatalf("expected cleared container id, got %q", *loaded.ContainerID)
	}
}

func TestTaskRepo_CreateAndLoad(t *testing.T) {
	db := openSQLiteTestDB(t)
	defer db.Close()

	sessionRepo := sqlite.NewSessionRepo(db)
	taskRepo := sqlite.NewTaskRepo(db)
	session := mustCreateSession(t, sessionRepo)

	startedAt := time.Unix(1_700_000_100, 0).UTC()
	endedAt := time.Unix(1_700_000_200, 0).UTC()
	failureReason := "failed to start"
	input := sqlite.Task{
		ID:            "task-1",
		SessionID:     session.ID,
		InputPayload:  `{"kind":"demo"}`,
		Status:        "failed",
		StartedAt:     &startedAt,
		EndedAt:       &endedAt,
		FailureReason: &failureReason,
	}

	created, err := taskRepo.Create(context.Background(), input)
	if err != nil {
		t.Fatalf("create task: %v", err)
	}

	loaded, err := taskRepo.Get(context.Background(), input.ID)
	if err != nil {
		t.Fatalf("get task: %v", err)
	}
	assertTaskEqual(t, created, loaded)
}

func TestEventRepo_AllowsSessionLevelEventWithoutTaskID(t *testing.T) {
	db := openSQLiteTestDB(t)
	defer db.Close()

	sessionRepo := sqlite.NewSessionRepo(db)
	eventRepo := sqlite.NewEventRepo(db)
	session := mustCreateSessionWithID(t, sessionRepo, "session-runtime")
	createdAt := time.Unix(1_700_000_250, 0).UTC()

	created, err := eventRepo.Create(context.Background(), sqlite.Event{
		ID:         "event-session-level",
		SessionID:  session.ID,
		TaskID:     nil,
		SequenceNo: 1,
		EventType:  "runtime.started",
		Payload:    `{"state":"ready"}`,
		CreatedAt:  createdAt,
	})
	if err != nil {
		t.Fatalf("create session-level event: %v", err)
	}
	if created.TaskID != nil {
		t.Fatalf("expected created event task id to be nil, got %v", *created.TaskID)
	}

	events, err := eventRepo.ListBySessionID(context.Background(), session.ID)
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if events[0].TaskID != nil {
		t.Fatalf("expected loaded event task id to be nil, got %v", *events[0].TaskID)
	}
}

func TestEventRepo_CreateAndListBySession(t *testing.T) {
	db := openSQLiteTestDB(t)
	defer db.Close()

	sessionRepo := sqlite.NewSessionRepo(db)
	taskRepo := sqlite.NewTaskRepo(db)
	eventRepo := sqlite.NewEventRepo(db)
	session := mustCreateSession(t, sessionRepo)
	task := mustCreateTask(t, taskRepo, session.ID)
	createdAt1 := time.Unix(1_700_000_300, 0).UTC()
	createdAt2 := time.Unix(1_700_000_400, 0).UTC()

	_, err := eventRepo.Create(context.Background(), sqlite.Event{
		ID:         "event-1",
		SessionID:  session.ID,
		TaskID:     stringPtr(task.ID),
		SequenceNo: 1,
		EventType:  "started",
		Payload:    `{"step":1}`,
		CreatedAt:  createdAt1,
	})
	if err != nil {
		t.Fatalf("create first event: %v", err)
	}
	_, err = eventRepo.Create(context.Background(), sqlite.Event{
		ID:         "event-2",
		SessionID:  session.ID,
		TaskID:     stringPtr(task.ID),
		SequenceNo: 2,
		EventType:  "completed",
		Payload:    `{"step":2}`,
		CreatedAt:  createdAt2,
	})
	if err != nil {
		t.Fatalf("create second event: %v", err)
	}

	events, err := eventRepo.ListBySessionID(context.Background(), session.ID)
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("expected 2 events, got %d", len(events))
	}
	if events[0].SequenceNo != 1 || events[1].SequenceNo != 2 {
		t.Fatalf("expected sequence ordering, got %+v", events)
	}
}

func TestEventRepo_RejectsTaskFromDifferentSession(t *testing.T) {
	db := openSQLiteTestDB(t)
	defer db.Close()

	sessionRepo := sqlite.NewSessionRepo(db)
	taskRepo := sqlite.NewTaskRepo(db)
	eventRepo := sqlite.NewEventRepo(db)
	sessionA := mustCreateSessionWithID(t, sessionRepo, "session-a")
	sessionB := mustCreateSessionWithID(t, sessionRepo, "session-b")
	taskA := mustCreateTask(t, taskRepo, sessionA.ID)

	_, err := eventRepo.Create(context.Background(), sqlite.Event{
		ID:         "event-cross-session",
		SessionID:  sessionB.ID,
		TaskID:     stringPtr(taskA.ID),
		SequenceNo: 1,
		EventType:  "started",
		Payload:    "{}",
		CreatedAt:  time.Unix(1_700_000_700, 0).UTC(),
	})
	if err == nil {
		t.Fatal("expected cross-session event insert to fail")
	}
}

func TestEventRepo_RejectsTaskFromDifferentSession_OnSecondConnection(t *testing.T) {
	db := openSQLiteTestDB(t)
	defer db.Close()

	db.SetMaxOpenConns(2)

	sessionRepo := sqlite.NewSessionRepo(db)
	taskRepo := sqlite.NewTaskRepo(db)
	eventRepo := sqlite.NewEventRepo(db)
	sessionA := mustCreateSessionWithID(t, sessionRepo, "session-a")
	sessionB := mustCreateSessionWithID(t, sessionRepo, "session-b")
	taskA := mustCreateTask(t, taskRepo, sessionA.ID)

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(context.Background(), "SELECT 1"); err != nil {
		t.Fatalf("pin connection: %v", err)
	}

	_, err = eventRepo.Create(context.Background(), sqlite.Event{
		ID:         "event-cross-session-2",
		SessionID:  sessionB.ID,
		TaskID:     stringPtr(taskA.ID),
		SequenceNo: 1,
		EventType:  "started",
		Payload:    "{}",
		CreatedAt:  time.Unix(1_700_000_710, 0).UTC(),
	})
	if err == nil {
		t.Fatal("expected cross-session event insert on second connection to fail")
	}
}

func TestEventRepo_RejectsDuplicateSequenceNumber(t *testing.T) {
	db := openSQLiteTestDB(t)
	defer db.Close()

	sessionRepo := sqlite.NewSessionRepo(db)
	taskRepo := sqlite.NewTaskRepo(db)
	eventRepo := sqlite.NewEventRepo(db)
	session := mustCreateSessionWithID(t, sessionRepo, "session-seq")
	task := mustCreateTask(t, taskRepo, session.ID)

	_, err := eventRepo.Create(context.Background(), sqlite.Event{
		ID:         "event-1",
		SessionID:  session.ID,
		TaskID:     stringPtr(task.ID),
		SequenceNo: 1,
		EventType:  "started",
		Payload:    "{}",
		CreatedAt:  time.Unix(1_700_000_720, 0).UTC(),
	})
	if err != nil {
		t.Fatalf("create first event: %v", err)
	}

	_, err = eventRepo.Create(context.Background(), sqlite.Event{
		ID:         "event-2",
		SessionID:  session.ID,
		TaskID:     stringPtr(task.ID),
		SequenceNo: 1,
		EventType:  "duplicate",
		Payload:    "{}",
		CreatedAt:  time.Unix(1_700_000_730, 0).UTC(),
	})
	if err == nil {
		t.Fatal("expected duplicate sequence number to fail")
	}
}

func TestContainerRepo_CreateAndLoad(t *testing.T) {
	db := openSQLiteTestDB(t)
	defer db.Close()

	sessionRepo := sqlite.NewSessionRepo(db)
	containerRepo := sqlite.NewContainerRepo(db)
	session := mustCreateSession(t, sessionRepo)
	createdAt := time.Unix(1_700_000_500, 0).UTC()
	lastSeenAt := time.Unix(1_700_000_600, 0).UTC()

	input := sqlite.Container{
		ID:                "container-1",
		SessionID:         session.ID,
		DockerContainerID: "docker-1",
		ImageRef:          "example/image:latest",
		RuntimeStatus:     "running",
		MountedWorkspace:  "/tmp/workspace",
		CreatedAt:         createdAt,
		LastSeenAt:        lastSeenAt,
	}

	created, err := containerRepo.Create(context.Background(), input)
	if err != nil {
		t.Fatalf("create container: %v", err)
	}

	loaded, err := containerRepo.Get(context.Background(), input.ID)
	if err != nil {
		t.Fatalf("get container: %v", err)
	}
	assertContainerEqual(t, created, loaded)
}

func TestEventRepo_RejectsUnknownTask(t *testing.T) {
	db := openSQLiteTestDB(t)
	defer db.Close()

	sessionRepo := sqlite.NewSessionRepo(db)
	eventRepo := sqlite.NewEventRepo(db)
	session := mustCreateSessionWithID(t, sessionRepo, "session-missing-task")
	missingTaskID := "task-missing"

	_, err := eventRepo.Create(context.Background(), sqlite.Event{
		ID:         "event-missing-task",
		SessionID:  session.ID,
		TaskID:     &missingTaskID,
		SequenceNo: 1,
		EventType:  "started",
		Payload:    "{}",
		CreatedAt:  time.Unix(1_700_000_740, 0).UTC(),
	})
	if err == nil {
		t.Fatal("expected event creation with unknown task to fail")
	}
}

func TestTaskRepo_CreateAndLoadWithNilNullableFields(t *testing.T) {
	db := openSQLiteTestDB(t)
	defer db.Close()

	sessionRepo := sqlite.NewSessionRepo(db)
	taskRepo := sqlite.NewTaskRepo(db)
	session := mustCreateSessionWithID(t, sessionRepo, "session-nil")

	created, err := taskRepo.Create(context.Background(), sqlite.Task{
		ID:           "task-nil",
		SessionID:    session.ID,
		InputPayload: `{"kind":"demo"}`,
		Status:       "pending",
	})
	if err != nil {
		t.Fatalf("create task: %v", err)
	}

	loaded, err := taskRepo.Get(context.Background(), created.ID)
	if err != nil {
		t.Fatalf("get task: %v", err)
	}
	if loaded.StartedAt != nil || loaded.EndedAt != nil || loaded.FailureReason != nil {
		t.Fatalf("expected nil nullable fields, got %+v", loaded)
	}
}

func openSQLiteTestDB(t *testing.T) *sql.DB {
	t.Helper()

	dsn := filepath.Join(t.TempDir(), "store.db")
	db, err := sqlite.Open(dsn)
	if err != nil {
		t.Fatalf("open sqlite db: %v", err)
	}

	return db
}

func tableExists(t *testing.T, db *sql.DB, name string) bool {
	t.Helper()

	row := db.QueryRow(`select count(*) from sqlite_master where type = 'table' and name = ?`, name)
	var count int
	if err := row.Scan(&count); err != nil {
		t.Fatalf("check table %q: %v", name, err)
	}
	return count == 1
}

func mustCreateSession(t *testing.T, repo *sqlite.SessionRepo) sqlite.Session {
	t.Helper()

	now := time.Unix(1_700_000_000, 123_000_000).UTC()
	session, err := repo.Create(context.Background(), sqlite.Session{
		ID:            "session-1",
		AgentID:       "agent-1",
		WorkspaceMode: "workspace",
		WorkspacePath: "/tmp/workspace",
		Status:        "pending",
		CreatedAt:     now,
		UpdatedAt:     now,
	})
	if err != nil {
		t.Fatalf("create session: %v", err)
	}
	return session
}

func mustCreateSessionWithID(t *testing.T, repo *sqlite.SessionRepo, id string) sqlite.Session {
	t.Helper()

	now := time.Unix(1_700_000_000, 123_000_000).UTC()
	session, err := repo.Create(context.Background(), sqlite.Session{
		ID:            id,
		AgentID:       "agent-1",
		WorkspaceMode: "workspace",
		WorkspacePath: "/tmp/workspace",
		Status:        "pending",
		CreatedAt:     now,
		UpdatedAt:     now,
	})
	if err != nil {
		t.Fatalf("create session: %v", err)
	}
	return session
}

func mustCreateContainerWithID(t *testing.T, repo *sqlite.ContainerRepo, id, sessionID string) sqlite.Container {
	t.Helper()

	createdAt := time.Unix(1_700_000_500, 0).UTC()
	lastSeenAt := time.Unix(1_700_000_600, 0).UTC()
	container, err := repo.Create(context.Background(), sqlite.Container{
		ID:                id,
		SessionID:         sessionID,
		DockerContainerID: "docker-" + id,
		ImageRef:          "example/image:latest",
		RuntimeStatus:     "running",
		MountedWorkspace:  "/tmp/workspace",
		CreatedAt:         createdAt,
		LastSeenAt:        lastSeenAt,
	})
	if err != nil {
		t.Fatalf("create container: %v", err)
	}
	return container
}

func mustCreateTask(t *testing.T, repo *sqlite.TaskRepo, sessionID string) sqlite.Task {
	t.Helper()

	startedAt := time.Unix(1_700_000_100, 0).UTC()
	task, err := repo.Create(context.Background(), sqlite.Task{
		ID:           "task-1",
		SessionID:    sessionID,
		InputPayload: `{"kind":"demo"}`,
		Status:       "failed",
		StartedAt:    &startedAt,
	})
	if err != nil {
		t.Fatalf("create task: %v", err)
	}
	return task
}

func assertSessionEqual(t *testing.T, want, got sqlite.Session) {
	t.Helper()

	if want.ID != got.ID ||
		want.AgentID != got.AgentID ||
		want.WorkspaceMode != got.WorkspaceMode ||
		want.WorkspacePath != got.WorkspacePath ||
		want.Status != got.Status ||
		!want.CreatedAt.Equal(got.CreatedAt) ||
		!want.UpdatedAt.Equal(got.UpdatedAt) {
		t.Fatalf("unexpected session\nwant: %+v\ngot:  %+v", want, got)
	}
	if want.ContainerID == nil || got.ContainerID == nil {
		if want.ContainerID != got.ContainerID {
			t.Fatalf("unexpected container id\nwant: %+v\ngot:  %+v", want.ContainerID, got.ContainerID)
		}
		return
	}
	if *want.ContainerID != *got.ContainerID {
		t.Fatalf("unexpected container id\nwant: %q\ngot:  %q", *want.ContainerID, *got.ContainerID)
	}
}

func assertTaskEqual(t *testing.T, want, got sqlite.Task) {
	t.Helper()

	if want.ID != got.ID ||
		want.SessionID != got.SessionID ||
		want.InputPayload != got.InputPayload ||
		want.Status != got.Status {
		t.Fatalf("unexpected task\nwant: %+v\ngot:  %+v", want, got)
	}
	if !timePtrEqual(want.StartedAt, got.StartedAt) || !timePtrEqual(want.EndedAt, got.EndedAt) {
		t.Fatalf("unexpected task timestamps\nwant: %+v\ngot:  %+v", want, got)
	}
	if !stringPtrEqual(want.FailureReason, got.FailureReason) {
		t.Fatalf("unexpected task failure reason\nwant: %+v\ngot:  %+v", want, got)
	}
}

func assertContainerEqual(t *testing.T, want, got sqlite.Container) {
	t.Helper()

	if want.ID != got.ID ||
		want.SessionID != got.SessionID ||
		want.DockerContainerID != got.DockerContainerID ||
		want.ImageRef != got.ImageRef ||
		want.RuntimeStatus != got.RuntimeStatus ||
		want.MountedWorkspace != got.MountedWorkspace {
		t.Fatalf("unexpected container\nwant: %+v\ngot:  %+v", want, got)
	}
	if !want.CreatedAt.Equal(got.CreatedAt) || !want.LastSeenAt.Equal(got.LastSeenAt) {
		t.Fatalf("unexpected container timestamps\nwant: %+v\ngot:  %+v", want, got)
	}
}

func timePtrEqual(a, b *time.Time) bool {
	switch {
	case a == nil && b == nil:
		return true
	case a == nil || b == nil:
		return false
	default:
		return a.Equal(*b)
	}
}

func stringPtrEqual(a, b *string) bool {
	switch {
	case a == nil && b == nil:
		return true
	case a == nil || b == nil:
		return false
	default:
		return *a == *b
	}
}

func stringPtr(s string) *string {
	return &s
}

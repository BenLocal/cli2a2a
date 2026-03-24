package sqlite

import (
	"context"
	"database/sql"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

type Session struct {
	ID            string
	AgentID       string
	WorkspaceMode string
	WorkspacePath string
	ContainerID   *string
	Status        string
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

type Task struct {
	ID            string
	SessionID     string
	InputPayload  string
	Status        string
	StartedAt     *time.Time
	EndedAt       *time.Time
	FailureReason *string
}

type Event struct {
	ID         string
	SessionID  string
	TaskID     *string
	SequenceNo int64
	EventType  string
	Payload    string
	CreatedAt  time.Time
}

type Container struct {
	ID                string
	SessionID         string
	DockerContainerID string
	ImageRef          string
	RuntimeStatus     string
	MountedWorkspace  string
	CreatedAt         time.Time
	LastSeenAt        time.Time
}

func Open(dsn string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", withForeignKeysPragma(dsn))
	if err != nil {
		return nil, err
	}

	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, err
	}

	if err := Migrate(context.Background(), db); err != nil {
		_ = db.Close()
		return nil, err
	}

	return db, nil
}

func withForeignKeysPragma(dsn string) string {
	if strings.Contains(dsn, "?") {
		return dsn + "&_pragma=foreign_keys(1)"
	}
	return dsn + "?_pragma=foreign_keys(1)"
}

func timeToUnixNano(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UTC().UnixNano()
}

func unixNanoToTime(v int64) time.Time {
	if v == 0 {
		return time.Time{}
	}
	return time.Unix(0, v).UTC()
}

func timePtrToValue(t *time.Time) any {
	if t == nil || t.IsZero() {
		return nil
	}
	return t.UTC().UnixNano()
}

func stringPtrToValue(s *string) any {
	if s == nil {
		return nil
	}
	return *s
}

func nullStringToPtr(v sql.NullString) *string {
	if !v.Valid {
		return nil
	}
	s := v.String
	return &s
}

func nullInt64ToTimePtr(v sql.NullInt64) *time.Time {
	if !v.Valid || v.Int64 == 0 {
		return nil
	}
	t := time.Unix(0, v.Int64).UTC()
	return &t
}

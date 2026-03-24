package sqlite

import (
	"context"
	"database/sql"
)

func Migrate(ctx context.Context, db *sql.DB) error {
	statements := []string{
		`CREATE TABLE IF NOT EXISTS sessions (
			id TEXT PRIMARY KEY,
			agent_id TEXT NOT NULL,
			workspace_mode TEXT NOT NULL,
			workspace_path TEXT NOT NULL,
			container_id TEXT,
			status TEXT NOT NULL,
			created_at INTEGER NOT NULL,
			updated_at INTEGER NOT NULL,
			FOREIGN KEY (container_id) REFERENCES containers(id) ON DELETE SET NULL
		)`,
		`CREATE TABLE IF NOT EXISTS tasks (
			id TEXT PRIMARY KEY,
			session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
			input_payload TEXT NOT NULL,
			status TEXT NOT NULL,
			started_at INTEGER,
			ended_at INTEGER,
			failure_reason TEXT,
			UNIQUE(id, session_id)
		)`,
		`CREATE TABLE IF NOT EXISTS events (
			id TEXT PRIMARY KEY,
			session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
			task_id TEXT,
			sequence_no INTEGER NOT NULL,
			event_type TEXT NOT NULL,
			payload TEXT NOT NULL,
			created_at INTEGER NOT NULL,
			FOREIGN KEY (task_id, session_id) REFERENCES tasks(id, session_id) ON DELETE CASCADE,
			UNIQUE(session_id, sequence_no)
		)`,
		`CREATE TABLE IF NOT EXISTS containers (
			id TEXT PRIMARY KEY,
			session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
			docker_container_id TEXT NOT NULL,
			image_ref TEXT NOT NULL,
			runtime_status TEXT NOT NULL,
			mounted_workspace TEXT NOT NULL,
			created_at INTEGER NOT NULL,
			last_seen_at INTEGER NOT NULL
		)`,
		`CREATE TRIGGER IF NOT EXISTS sessions_validate_container_binding_insert
			BEFORE INSERT ON sessions
			FOR EACH ROW
			WHEN NEW.container_id IS NOT NULL
		BEGIN
			SELECT RAISE(ABORT, 'session container must belong to the same session')
			WHERE NOT EXISTS (
				SELECT 1
				FROM containers
				WHERE id = NEW.container_id AND session_id = NEW.id
			);
		END`,
		`CREATE TRIGGER IF NOT EXISTS sessions_validate_container_binding_update
			BEFORE UPDATE OF container_id ON sessions
			FOR EACH ROW
			WHEN NEW.container_id IS NOT NULL
		BEGIN
			SELECT RAISE(ABORT, 'session container must belong to the same session')
			WHERE NOT EXISTS (
				SELECT 1
				FROM containers
				WHERE id = NEW.container_id AND session_id = NEW.id
			);
		END`,
		`CREATE INDEX IF NOT EXISTS idx_tasks_session_id ON tasks(session_id)`,
		`CREATE INDEX IF NOT EXISTS idx_events_session_id ON events(session_id)`,
		`CREATE INDEX IF NOT EXISTS idx_events_task_id ON events(task_id)`,
		`CREATE INDEX IF NOT EXISTS idx_containers_session_id ON containers(session_id)`,
	}

	for _, stmt := range statements {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}

	return nil
}

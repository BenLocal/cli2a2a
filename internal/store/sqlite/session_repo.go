package sqlite

import (
	"context"
	"database/sql"
)

type SessionRepo struct {
	db *sql.DB
}

func NewSessionRepo(db *sql.DB) *SessionRepo {
	return &SessionRepo{db: db}
}

func (r *SessionRepo) Create(ctx context.Context, session Session) (Session, error) {
	_, err := r.db.ExecContext(ctx, `
		INSERT INTO sessions (
			id, agent_id, workspace_mode, workspace_path, container_id, status, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
	`,
		session.ID,
		session.AgentID,
		session.WorkspaceMode,
		session.WorkspacePath,
		stringPtrToValue(session.ContainerID),
		session.Status,
		timeToUnixNano(session.CreatedAt),
		timeToUnixNano(session.UpdatedAt),
	)
	if err != nil {
		return Session{}, err
	}

	return session, nil
}

func (r *SessionRepo) Get(ctx context.Context, id string) (Session, error) {
	row := r.db.QueryRowContext(ctx, `
		SELECT id, agent_id, workspace_mode, workspace_path, container_id, status, created_at, updated_at
		FROM sessions
		WHERE id = ?
	`, id)

	var session Session
	var containerID sql.NullString
	var createdAt int64
	var updatedAt int64

	if err := row.Scan(
		&session.ID,
		&session.AgentID,
		&session.WorkspaceMode,
		&session.WorkspacePath,
		&containerID,
		&session.Status,
		&createdAt,
		&updatedAt,
	); err != nil {
		return Session{}, err
	}

	session.ContainerID = nullStringToPtr(containerID)
	session.CreatedAt = unixNanoToTime(createdAt)
	session.UpdatedAt = unixNanoToTime(updatedAt)

	return session, nil
}

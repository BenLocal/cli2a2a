package sqlite

import (
	"context"
	"database/sql"
	"time"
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

func (r *SessionRepo) Delete(ctx context.Context, id string) error {
	result, err := r.db.ExecContext(ctx, `
		DELETE FROM sessions
		WHERE id = ?
	`, id)
	if err != nil {
		return err
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rowsAffected == 0 {
		return sql.ErrNoRows
	}

	return nil
}

// SetContainerID binds the session to a container or clears the binding when containerID is nil.
func (r *SessionRepo) SetContainerID(ctx context.Context, sessionID string, containerID *string) error {
	now := timeToUnixNano(time.Now().UTC())
	result, err := r.db.ExecContext(ctx, `
		UPDATE sessions
		SET container_id = ?, updated_at = ?
		WHERE id = ?
	`,
		stringPtrToValue(containerID),
		now,
		sessionID,
	)
	if err != nil {
		return err
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rowsAffected == 0 {
		return sql.ErrNoRows
	}

	return nil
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

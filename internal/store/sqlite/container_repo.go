package sqlite

import (
	"context"
	"database/sql"
)

type ContainerRepo struct {
	db *sql.DB
}

func NewContainerRepo(db *sql.DB) *ContainerRepo {
	return &ContainerRepo{db: db}
}

func (r *ContainerRepo) Create(ctx context.Context, container Container) (Container, error) {
	_, err := r.db.ExecContext(ctx, `
		INSERT INTO containers (
			id, session_id, docker_container_id, image_ref, runtime_status, mounted_workspace, created_at, last_seen_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
	`,
		container.ID,
		container.SessionID,
		container.DockerContainerID,
		container.ImageRef,
		container.RuntimeStatus,
		container.MountedWorkspace,
		timeToUnixNano(container.CreatedAt),
		timeToUnixNano(container.LastSeenAt),
	)
	if err != nil {
		return Container{}, err
	}

	return container, nil
}

func (r *ContainerRepo) Get(ctx context.Context, id string) (Container, error) {
	row := r.db.QueryRowContext(ctx, `
		SELECT id, session_id, docker_container_id, image_ref, runtime_status, mounted_workspace, created_at, last_seen_at
		FROM containers
		WHERE id = ?
	`, id)

	var container Container
	var createdAt int64
	var lastSeenAt int64

	if err := row.Scan(
		&container.ID,
		&container.SessionID,
		&container.DockerContainerID,
		&container.ImageRef,
		&container.RuntimeStatus,
		&container.MountedWorkspace,
		&createdAt,
		&lastSeenAt,
	); err != nil {
		return Container{}, err
	}

	container.CreatedAt = unixNanoToTime(createdAt)
	container.LastSeenAt = unixNanoToTime(lastSeenAt)

	return container, nil
}

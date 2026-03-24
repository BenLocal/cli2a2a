package sqlite

import (
	"context"
	"database/sql"
)

type TaskRepo struct {
	db *sql.DB
}

func NewTaskRepo(db *sql.DB) *TaskRepo {
	return &TaskRepo{db: db}
}

func (r *TaskRepo) Create(ctx context.Context, task Task) (Task, error) {
	_, err := r.db.ExecContext(ctx, `
		INSERT INTO tasks (
			id, session_id, input_payload, status, started_at, ended_at, failure_reason
		) VALUES (?, ?, ?, ?, ?, ?, ?)
	`,
		task.ID,
		task.SessionID,
		task.InputPayload,
		task.Status,
		timePtrToValue(task.StartedAt),
		timePtrToValue(task.EndedAt),
		stringPtrToValue(task.FailureReason),
	)
	if err != nil {
		return Task{}, err
	}

	return task, nil
}

func (r *TaskRepo) Update(ctx context.Context, task Task) (Task, error) {
	_, err := r.db.ExecContext(ctx, `
		UPDATE tasks
		SET input_payload = ?, status = ?, started_at = ?, ended_at = ?, failure_reason = ?
		WHERE id = ?
	`,
		task.InputPayload,
		task.Status,
		timePtrToValue(task.StartedAt),
		timePtrToValue(task.EndedAt),
		stringPtrToValue(task.FailureReason),
		task.ID,
	)
	if err != nil {
		return Task{}, err
	}

	return task, nil
}

func (r *TaskRepo) Get(ctx context.Context, id string) (Task, error) {
	row := r.db.QueryRowContext(ctx, `
		SELECT id, session_id, input_payload, status, started_at, ended_at, failure_reason
		FROM tasks
		WHERE id = ?
	`, id)

	var task Task
	var startedAt sql.NullInt64
	var endedAt sql.NullInt64
	var failureReason sql.NullString

	if err := row.Scan(
		&task.ID,
		&task.SessionID,
		&task.InputPayload,
		&task.Status,
		&startedAt,
		&endedAt,
		&failureReason,
	); err != nil {
		return Task{}, err
	}

	task.StartedAt = nullInt64ToTimePtr(startedAt)
	task.EndedAt = nullInt64ToTimePtr(endedAt)
	task.FailureReason = nullStringToPtr(failureReason)

	return task, nil
}

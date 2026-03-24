package sqlite

import (
	"context"
	"database/sql"
)

type EventRepo struct {
	db *sql.DB
}

func NewEventRepo(db *sql.DB) *EventRepo {
	return &EventRepo{db: db}
}

func (r *EventRepo) Create(ctx context.Context, event Event) (Event, error) {
	_, err := r.db.ExecContext(ctx, `
		INSERT INTO events (
			id, session_id, task_id, sequence_no, event_type, payload, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?)
	`,
		event.ID,
		event.SessionID,
		stringPtrToValue(event.TaskID),
		event.SequenceNo,
		event.EventType,
		event.Payload,
		timeToUnixNano(event.CreatedAt),
	)
	if err != nil {
		return Event{}, err
	}

	return event, nil
}

func (r *EventRepo) ListBySessionID(ctx context.Context, sessionID string) ([]Event, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT id, session_id, task_id, sequence_no, event_type, payload, created_at
		FROM events
		WHERE session_id = ?
		ORDER BY sequence_no ASC
	`, sessionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var events []Event
	for rows.Next() {
		var event Event
		var taskID sql.NullString
		var createdAt int64
		if err := rows.Scan(
			&event.ID,
			&event.SessionID,
			&taskID,
			&event.SequenceNo,
			&event.EventType,
			&event.Payload,
			&createdAt,
		); err != nil {
			return nil, err
		}
		event.TaskID = nullStringToPtr(taskID)
		event.CreatedAt = unixNanoToTime(createdAt)
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return events, nil
}

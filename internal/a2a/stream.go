package a2a

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"cli2a2a/internal/runtime"
)

type streamEvent struct {
	ID         string          `json:"id"`
	SessionID  string          `json:"session_id"`
	TaskID     *string         `json:"task_id,omitempty"`
	SequenceNo int64           `json:"sequence_no"`
	Type       string          `json:"type"`
	Payload    json.RawMessage `json:"payload,omitempty"`
	CreatedAt  time.Time       `json:"created_at"`
}

func decodeJSONBody(r *http.Request, dst any) error {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra json.RawMessage
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return errors.New("request body must contain a single JSON object")
		}
		return err
	}
	if len(extra) != 0 {
		return errors.New("request body must contain a single JSON object")
	}
	return nil
}

func writeSSEEvents(w http.ResponseWriter, events []runtime.Event) {
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	flusher, _ := w.(http.Flusher)
	for _, event := range events {
		_ = writeSSEEvent(w, streamEventFromRuntime(event))
		if flusher != nil {
			flusher.Flush()
		}
	}
}

func writeSSEEvent(w http.ResponseWriter, event streamEvent) error {
	var buf bytes.Buffer
	if event.Type != "" {
		if _, err := fmt.Fprintf(&buf, "event: %s\n", event.Type); err != nil {
			return err
		}
	}
	if event.ID != "" {
		if _, err := fmt.Fprintf(&buf, "id: %s\n", event.ID); err != nil {
			return err
		}
	}

	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(&buf, "data: %s\n\n", payload); err != nil {
		return err
	}

	_, err = w.Write(buf.Bytes())
	return err
}

func streamEventFromRuntime(event runtime.Event) streamEvent {
	return streamEvent{
		ID:         event.ID,
		SessionID:  event.SessionID,
		TaskID:     event.TaskID,
		SequenceNo: event.SequenceNo,
		Type:       string(event.Type),
		Payload:    event.Payload,
		CreatedAt:  event.CreatedAt.UTC(),
	}
}

func isValidationError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "required") || strings.Contains(msg, "invalid") || strings.Contains(msg, "must")
}

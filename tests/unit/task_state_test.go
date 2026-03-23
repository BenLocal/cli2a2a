package unit_test

import (
	"testing"

	"cli2a2a/internal/core"
)

func TestTaskState_AllowsOrderedTransitions(t *testing.T) {
	state := core.TaskPending
	state = core.MustTransition(state, core.TaskStarting)
	state = core.MustTransition(state, core.TaskStreaming)
	state = core.MustTransition(state, core.TaskCompleted)

	if state != core.TaskCompleted {
		t.Fatalf("expected completed, got %s", state)
	}
}

func TestTaskState_RejectsInvalidTransition(t *testing.T) {
	if err := core.ValidateTransition(core.TaskPending, core.TaskCompleted); err == nil {
		t.Fatal("expected invalid transition error")
	}
}

package unit_test

import (
	"testing"

	"cli2a2a/internal/core"
)

func TestTaskState_AllowsOrderedTransitions(t *testing.T) {
	state := core.TaskPending
	if err := core.ValidateTransition(state, core.TaskStarting); err != nil {
		t.Fatalf("expected pending -> starting to be valid: %v", err)
	}
	state = core.TaskStarting
	if err := core.ValidateTransition(state, core.TaskStreaming); err != nil {
		t.Fatalf("expected starting -> streaming to be valid: %v", err)
	}
	state = core.TaskStreaming
	if err := core.ValidateTransition(state, core.TaskCompleted); err != nil {
		t.Fatalf("expected streaming -> completed to be valid: %v", err)
	}
	state = core.TaskCompleted

	if state != core.TaskCompleted {
		t.Fatalf("expected completed, got %s", state)
	}
}

func TestTaskState_AllowsPendingCancellation(t *testing.T) {
	if err := core.ValidateTransition(core.TaskPending, core.TaskCancelled); err != nil {
		t.Fatalf("expected pending -> cancelled to be valid: %v", err)
	}
}

func TestTaskState_RejectsInvalidTransition(t *testing.T) {
	if err := core.ValidateTransition(core.TaskPending, core.TaskCompleted); err == nil {
		t.Fatal("expected invalid transition error")
	}
}

func TestTaskState_RejectsSelfTransition(t *testing.T) {
	if err := core.ValidateTransition(core.TaskPending, core.TaskPending); err == nil {
		t.Fatal("expected self-transition to be invalid")
	}
}

func TestTaskState_RejectsTerminalTransition(t *testing.T) {
	if err := core.ValidateTransition(core.TaskCompleted, core.TaskStarting); err == nil {
		t.Fatal("expected terminal state to reject further transitions")
	}
}

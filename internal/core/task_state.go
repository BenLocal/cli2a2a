package core

import "fmt"

var allowedTaskTransitions = map[TaskState]map[TaskState]struct{}{
	TaskPending: {
		TaskStarting: {},
	},
	TaskStarting: {
		TaskStreaming:    {},
		TaskWaitingInput: {},
		TaskCompleted:    {},
		TaskFailed:       {},
		TaskCancelled:    {},
		TaskRuntimeLost:  {},
	},
	TaskStreaming: {
		TaskWaitingInput: {},
		TaskCompleted:    {},
		TaskFailed:       {},
		TaskCancelled:    {},
		TaskRuntimeLost:  {},
	},
	TaskWaitingInput: {
		TaskStarting:     {},
		TaskStreaming:    {},
		TaskCompleted:    {},
		TaskFailed:       {},
		TaskCancelled:    {},
		TaskRuntimeLost:  {},
	},
}

func ValidateTransition(from, to TaskState) error {
	if from == to {
		return fmt.Errorf("invalid task transition from %q to %q", from, to)
	}

	nextStates, ok := allowedTaskTransitions[from]
	if !ok {
		return fmt.Errorf("invalid task transition from %q to %q", from, to)
	}

	if _, ok := nextStates[to]; !ok {
		return fmt.Errorf("invalid task transition from %q to %q", from, to)
	}

	return nil
}

func MustTransition(from, to TaskState) TaskState {
	if err := ValidateTransition(from, to); err != nil {
		panic(err)
	}

	return to
}

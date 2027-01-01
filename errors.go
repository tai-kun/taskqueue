// Package taskqueue provides an in-memory priority task queue with concurrency
// control, conflict policies, cancellation separation, timeout management,
// panic recovery, and state observation.
package taskqueue

import (
	"errors"
	"fmt"
	"time"
)

var (
	// ErrTaskCanceled indicates that a task was canceled.
	ErrTaskCanceled = errors.New("taskqueue: task canceled")
	// ErrQueueClosed indicates that a task was submitted to a closed queue.
	ErrQueueClosed = errors.New("taskqueue: queue closed")
	// ErrTaskIgnored indicates that a task was rejected by ConflictIgnore.
	ErrTaskIgnored = errors.New("taskqueue: task ignored due to conflict")
	// ErrTaskTimeout indicates that a task exceeded its execution timeout.
	ErrTaskTimeout = errors.New("taskqueue: task timed out")
	// ErrTaskPanicked indicates that a task panicked during execution.
	ErrTaskPanicked = errors.New("taskqueue: task panicked")
	// ErrInvalidOption indicates that an invalid argument or option was provided.
	ErrInvalidOption = errors.New("taskqueue: invalid option")
)

// TaskTimeoutError is returned when a task exceeds its configured timeout.
type TaskTimeoutError struct {
	Timeout time.Duration
}

// Error implements the error interface.
func (e *TaskTimeoutError) Error() string {
	return fmt.Sprintf("%s after %s", ErrTaskTimeout, e.Timeout)
}

// Unwrap returns ErrTaskTimeout.
func (e *TaskTimeoutError) Unwrap() error {
	return ErrTaskTimeout
}

// TaskIgnoredError is returned when ConflictIgnore prevents a task from being queued.
type TaskIgnoredError struct {
	Name string
	Key  string
}

// Error implements the error interface.
func (e *TaskIgnoredError) Error() string {
	if e.Key != "" {
		return fmt.Sprintf("%s (key=%q)", ErrTaskIgnored, e.Key)
	}
	if e.Name != "" {
		return fmt.Sprintf("%s (name=%q)", ErrTaskIgnored, e.Name)
	}
	return ErrTaskIgnored.Error()
}

// Unwrap returns ErrTaskIgnored.
func (e *TaskIgnoredError) Unwrap() error {
	return ErrTaskIgnored
}

// PanicError wraps a value recovered from a panicking task along with its stack trace.
type PanicError struct {
	Value any
	Stack []byte
}

// Error implements the error interface.
func (e *PanicError) Error() string {
	return fmt.Sprintf("%s: %v", ErrTaskPanicked, e.Value)
}

// Unwrap returns ErrTaskPanicked.
func (e *PanicError) Unwrap() error {
	return ErrTaskPanicked
}

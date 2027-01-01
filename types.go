package taskqueue

import (
	"regexp"
	"time"
)

// Status represents the lifecycle state of a task.
type Status int

const (
	// StatusQueued indicates that a task is waiting in the queue.
	StatusQueued Status = iota
	// StatusRunning indicates that a task is currently executing.
	StatusRunning
	// StatusFulfilled indicates that a task completed without error.
	StatusFulfilled
	// StatusRejected indicates that a task failed with an error or panic.
	StatusRejected
	// StatusCanceled indicates that a task was canceled or timed out.
	StatusCanceled
)

// String returns the human-readable name of the status.
func (s Status) String() string {
	switch s {
	case StatusQueued:
		return "queued"
	case StatusRunning:
		return "running"
	case StatusFulfilled:
		return "fulfilled"
	case StatusRejected:
		return "rejected"
	case StatusCanceled:
		return "canceled"
	default:
		return "unknown"
	}
}

// ConflictPolicy determines how Add handles an active task with the same key or name.
type ConflictPolicy int

const (
	// ConflictAllow permits concurrent or duplicate active tasks with the same identifier.
	ConflictAllow ConflictPolicy = iota
	// ConflictReplace cancels conflicting active tasks before enqueuing the new task.
	ConflictReplace
	// ConflictIgnore rejects the new task with *TaskIgnoredError when a conflict exists.
	ConflictIgnore
)

// TaskInfo is an immutable snapshot of a task's metadata and lifecycle state.
type TaskInfo struct {
	ID         string
	Name       string
	Key        string
	Priority   int
	Status     Status
	CreatedAt  time.Time
	StartedAt  time.Time
	FinishedAt time.Time
	Err        error
}

// Snapshot is an immutable point-in-time view of a Queue.
type Snapshot struct {
	Tasks        []TaskInfo
	QueuedCount  int
	RunningCount int
	Paused       bool
	Closed       bool
	Idle         bool
}

// WaitSummary aggregates completion counts for tasks tracked by Wait, WaitAll, or Drain.
type WaitSummary struct {
	Total     int
	Fulfilled int
	Rejected  int
	Canceled  int
}

// Matcher reports whether a task matches a selection predicate.
type Matcher func(TaskInfo) bool

// MatchKey returns a Matcher that selects tasks with the given Key.
func MatchKey(key string) Matcher {
	return func(info TaskInfo) bool {
		return info.Key == key
	}
}

// MatchName returns a Matcher that selects tasks with the given Name.
func MatchName(name string) Matcher {
	return func(info TaskInfo) bool {
		return info.Name == name
	}
}

// MatchRegexp returns a Matcher that selects tasks whose Key or Name matches re.
// A nil regexp matches no tasks.
func MatchRegexp(re *regexp.Regexp) Matcher {
	if re == nil {
		return func(TaskInfo) bool { return false }
	}
	return func(info TaskInfo) bool {
		return re.MatchString(info.Key) || re.MatchString(info.Name)
	}
}

// MatchFunc wraps fn as a Matcher. A nil fn matches no tasks.
func MatchFunc(fn func(TaskInfo) bool) Matcher {
	if fn == nil {
		return func(TaskInfo) bool { return false }
	}
	return fn
}

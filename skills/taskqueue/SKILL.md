---
name: taskqueue
description: "Use when implementing, configuring, debugging, or testing an in-memory priority task queue in Go with github.com/tai-kun/taskqueue. Covers concurrency limits, priority scheduling, execution vs. wait cancellation separation, timeouts and slot retention, conflict policies, matchers/waiting/shutdown, snapshots/subscriptions/history, and errors and panic safety."
---

# taskqueue

## Overview

`github.com/tai-kun/taskqueue` is an in-memory priority task queue for Go (`go 1.27.5`) with zero external runtime dependencies. It provides configurable concurrency control, priority + FIFO scheduling, conflict policies, separation between execution cancellation and wait cancellation, start-relative timeouts, slot retention, panic recovery, and immutable snapshot/subscription observability.

The zero value (`var q taskqueue.Queue`) is ready for use with unlimited concurrency and auto-start enabled.

## Installation

```sh
go get github.com/tai-kun/taskqueue
```

## Basic Usage

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/tai-kun/taskqueue"
)

func main() {
	q := taskqueue.New(
		taskqueue.WithConcurrency(2),
		taskqueue.WithDefaultTimeout(5*time.Second),
	)

	t := taskqueue.Add(q, func(ctx context.Context) (string, error) {
		return "done", nil
	}, taskqueue.WithName("example"), taskqueue.WithPriority(10))

	val, err := t.Wait(context.Background())
	if err != nil {
		panic(err)
	}
	fmt.Println(val)
}
```

- `New(opts ...Option) *Queue` defaults to unlimited concurrency (`0`), auto-start enabled (`Paused: false`), `maxHistory: 0`, `defaultTimeout: 0`, and `defaultConflictPolicy: ConflictAllow`. `nil` options passed to `New` or `Add` are ignored.
- `Add[T any](q *Queue, fn func(ctx context.Context) (T, error), opts ...TaskOption) *Task[T]` returns a handle with:
  - `ID() string` — globally unique task identifier (monotonically incremented string).
  - `Info() TaskInfo` — point-in-time snapshot of metadata, lifecycle status, timestamps, and error.
  - `Wait(ctx context.Context) (T, error)` — waits for settlement or `ctx` cancellation.
  - `Cancel(cause error) bool` — cancels the task execution itself; returns `false` if already settled (or `t.queue == nil`).
- `WaitAll(ctx)` tracks **only active tasks (`StatusQueued` / `StatusRunning`) at the time of the call**. Awaiting individual tasks first can cause `WaitAll` to return immediately with `WaitSummary{Total: 0}`.

## Scheduling

- **Concurrency**: `WithConcurrency(n int)` and `(*Queue).SetConcurrency(n int)` treat values `<= 0` as unlimited concurrency (negative values are clamped to `0`). Increasing the limit immediately starts eligible queued tasks (unless paused). Decreasing the limit does not interrupt already-running tasks; it suppresses new starts until `runningCount < concurrency`.
- **Priority & FIFO**: `WithPriority(p int)` schedules queued tasks with a binary heap ordered by `Priority` descending. Tasks with equal priority run in submission order (`seq` ascending, FIFO).
- **Auto-start, Pause, and Resume**: `WithAutoStart(false)` initializes the queue with `Paused: true`. `Pause()` stops queued tasks from starting while allowing running tasks to finish. `Resume()` clears the pause and starts eligible queued tasks. Both are idempotent and only notify subscribers when state actually changes.
- **Orthogonality with Admission**: `Pause()` / `Resume()` (execution) and `Close()` / `Reopen()` (admission) are orthogonal. `Close()` does not modify `Paused`, and `Reopen()` does not lift a pause (if unpaused when reopened, `Reopen()` immediately pumps queued tasks).
- **Idle State**: `Snapshot.Idle` is `QueuedCount == 0 && RunningCount == 0`. A paused empty queue has both `Paused: true` and `Idle: true`; if any task is queued, running, or retaining a slot after cancellation, `Idle` is `false`.

## Cancellation & Timeouts

### Execution vs. Wait Cancellation Separation

- **Wait cancellation** (`(*Task[T]).Wait(ctx)`, `(*Queue).Wait(ctx, matcher)`, `WaitAll(ctx)`, `Drain(ctx)`): canceling `ctx` aborts **only that wait call** and does not cancel any tasks. `Task.Wait` returns `(zero, context.Cause(ctx))`; `Queue.Wait`/`WaitAll`/`Drain` return the partial `WaitSummary` accumulated so far plus `context.Cause(ctx)`. Passing a `nil` `ctx` waits indefinitely.
- **Execution cancellation** (`(*Task[T]).Cancel(cause)`, `WithTaskContext(ctx)`, `(*Queue).Cancel(matcher, cause)`, `(*Queue).CancelAll(cause)`, `(*Queue).ClearQueue(cause)`): cancels the task(s) themselves. Passing a `nil` `cause` defaults to `ErrTaskCanceled`.

### Task Context (`WithTaskContext`)

- `WithTaskContext(ctx context.Context)` binds a cancellation context to the task execution itself.
- If `ctx` is already canceled when `Add` acquires the queue lock (and the queue is not closed), `Add` returns an already-settled `StatusCanceled` task with `context.Cause(ctx)` without enqueueing it or notifying listeners.
- While queued, `context.AfterFunc` watches `ctx` and cancels the task on cancellation. Right before launching `fn`, the queued watcher is stopped and `ctx.Err()` is rechecked. While running, a new watcher monitors `ctx` and is stopped when `fn` returns.
- Inside `fn(ctx)`, `ctx` is derived via `context.WithCancelCause(parent)` where `parent` is the task context (or `context.Background()` if none was supplied), so `context.Cause(ctx)` reflects cancellation causes, timeouts, and conflict replacements.

### Timeouts

- `WithDefaultTimeout(d time.Duration)` sets the queue-wide timeout measured from **task start** (`StatusRunning`), not from enqueue time. Values `<= 0` disable the default timeout (negative values are clamped to `0`).
- `WithTimeout(d time.Duration)` overrides the queue default for a single task.
- Explicitly passing `WithTimeout(0)` cancels the task with `&TaskTimeoutError{Timeout: 0}` **before** invoking `fn` (and does not consume a concurrency slot).
- Passing a negative duration to `WithTimeout` sets `hasTimeout: true` while skipping the `timeout == 0` and `timeout > 0` branches, effectively disabling the timeout for that task even when a positive `defaultTimeout` is set.
- Timeout timers are created with `time.AfterFunc` on start and stopped in `execute`'s `defer` upon return.

### Slot Retention

- When a running task is canceled (via `Task.Cancel`, `Queue.Cancel`, `CancelAll`, `WithTaskContext`, `ConflictReplace`, or timeout), the entry is immediately settled as `StatusCanceled`, removed from `active` and `conflicts`, recorded in `history` (if enabled), `done` is closed, and `cancelFn(cause)` is invoked.
- However, `RunningCount` is decremented **only when `fn` actually returns** inside `execute`'s `defer`. Until `fn` exits, its concurrency slot remains held and `Snapshot.Idle` stays `false`.
- Result commitment is race-free: `execute` writes `Task.result` only under `q.mu.Lock()` when `!e.settled && status == StatusFulfilled`, strictly before closing `done`. `Task.Wait` checks `finalStatus() != StatusFulfilled` and returns `(zero, finalErr)` without reading `Task.result`. A late return from a canceled `fn` never races with `Wait` and never overwrites the canceled status or error.
- Canceling a queued task, a pre-canceled task, or a `WithTimeout(0)` task never increments `RunningCount` and does not retain a slot.

## Conflict Policies

- `ConflictPolicy` values:
  - `ConflictAllow` (default) — permits concurrent or duplicate active tasks with the same identifier.
  - `ConflictReplace` — cancels all conflicting active tasks with `ErrTaskCanceled` before enqueueing the new task.
  - `ConflictIgnore` — rejects the new task with `&TaskIgnoredError{Name: cfg.name, Key: cfg.key}` without mutating queue state, history, or notifying listeners.
- Override the queue default (`WithDefaultConflictPolicy(p)`) per task via `WithConflictPolicy(p)`.
- Conflict detection uses `Key`, falling back to `Name` when `Key == ""`. If both `Key` and `Name` are empty, the policy is forced to `ConflictAllow`.
- Conflicts apply only to **active** (`StatusQueued` / `StatusRunning`) tasks, never to completed history.
- **Check order in `Add`**:
  1. `q == nil` → rejected `Task` wrapping `ErrInvalidOption` (`queue must not be nil`).
  2. `fn == nil` → rejected `Task` wrapping `ErrInvalidOption` (`task function must not be nil`).
  3. `q.closed` → rejected `Task` with `ErrQueueClosed` (takes precedence over pre-canceled context and conflict policies).
  4. `cfg.ctx != nil && cfg.ctx.Err() != nil` → canceled `Task` with `context.Cause(cfg.ctx)` (takes precedence over conflict policies).
  5. `ConflictIgnore` with an active conflict → rejected `Task` with `*TaskIgnoredError`.
  6. `ConflictReplace` → cancels active conflicting tasks, then enqueues the new task.
- All early rejections (steps 1–5) immediately populate `Status`, `Err`, `FinishedAt`, and internal final atomic state before closing `done`. They never mutate `active`, `conflicts`, `history`, or trigger `Subscribe` notifications.

## Matchers, Waiting & Shutdown

### Matchers

`type Matcher func(TaskInfo) bool` selects tasks for `Queue.Cancel` and `Queue.Wait`:

- `MatchKey(key string) Matcher` — exact match on `TaskInfo.Key`.
- `MatchName(name string) Matcher` — exact match on `TaskInfo.Name`.
- `MatchRegexp(re *regexp.Regexp) Matcher` — matches if `Key` or `Name` matches `re`; a `nil` regexp matches nothing.
- `MatchFunc(fn func(TaskInfo) bool) Matcher` — wraps a custom predicate; a `nil` `fn` matches nothing.

Passing a `nil` `Matcher` to `Queue.Cancel` returns `0`; to `Queue.Wait` returns `WaitSummary{}, nil`.

### Bulk Cancellation & Waiting

- `(*Queue).Cancel(matcher Matcher, cause error) int` — cancels all active tasks (queued and running) matching `matcher`; returns the count canceled.
- `(*Queue).CancelAll(cause error) int` — cancels all active tasks.
- `(*Queue).ClearQueue(cause error) int` — cancels only queued tasks without interrupting running tasks.
- `(*Queue).Wait(ctx context.Context, matcher Matcher) (WaitSummary, error)` — waits for active tasks matching `matcher` at call time. Tasks added later are excluded. Task failures and cancellations are tallied in `WaitSummary{Total, Fulfilled, Rejected, Canceled}` and do **not** cause `Wait` to return an error.
- `(*Queue).WaitAll(ctx context.Context) (WaitSummary, error)` — equivalent to `Wait(ctx, func(TaskInfo) bool { return true })`.

### Shutdown (`Close`, `Reopen`, `Drain`)

- `Close()` rejects subsequent `Add` calls with `ErrQueueClosed` while letting already queued and running tasks complete (idempotent). `Cancel`, `CancelAll`, and `ClearQueue` remain usable while closed.
- `Reopen()` allows new `Add` calls again and starts eligible queued tasks if the queue is not paused (idempotent).
- `Drain(ctx context.Context) (WaitSummary, error)` calls `Close()` followed by `WaitAll(ctx)`.

## Snapshots, Subscriptions & History

- `Status` constants (with `String()`):
  - `StatusQueued` (`"queued"`)
  - `StatusRunning` (`"running"`)
  - `StatusFulfilled` (`"fulfilled"`)
  - `StatusRejected` (`"rejected"`)
  - `StatusCanceled` (`"canceled"`)
  - Unknown values format as `"unknown"`.
- `TaskInfo` fields: `ID`, `Name`, `Key`, `Priority`, `Status`, `CreatedAt`, `StartedAt`, `FinishedAt`, `Err`.
- `Snapshot` fields: `Tasks []TaskInfo`, `QueuedCount`, `RunningCount`, `Paused`, `Closed`, `Idle`.
- `(*Queue).Snapshot() Snapshot` returns a snapshot with a fresh `Tasks` slice containing retained `history` followed by current `active` entries. Map iteration over active entries has unspecified order, so sort explicitly if display order matters.
- `(*Queue).Subscribe(listener func(Snapshot)) (unsubscribe func())`:
  - Invokes listeners **outside the queue mutex**, so reentrant calls into `Queue` from a listener will not deadlock.
  - Recovers and isolates any panic raised by a listener.
  - Passing a `nil` listener returns a no-op unsubscribe function.
  - The returned `unsubscribe` function is idempotent (`sync.Once`).
  - Listeners are registered by unique ID without deduplicating identical function values.
- `WithMaxHistory(n int)` retains up to `n` most recently settled tasks in completion order, evicting the oldest completed entry when the limit is exceeded. Values `<= 0` disable history retention.

## Errors & Panic Safety

### Sentinel Errors

- `ErrTaskCanceled` — task was canceled (default cause when `nil` is passed).
- `ErrQueueClosed` — task was submitted to a closed queue.
- `ErrTaskIgnored` — task was rejected by `ConflictIgnore`.
- `ErrTaskTimeout` — task exceeded its execution timeout.
- `ErrTaskPanicked` — task panicked during execution.
- `ErrInvalidOption` — invalid argument or option (e.g. `nil` queue or `nil` task function in `Add`).

### Structured Error Types

All structured error types implement `Error() string` and `Unwrap() error`:

- `*TaskTimeoutError{Timeout time.Duration}` — unwraps to `ErrTaskTimeout`.
- `*TaskIgnoredError{Name string, Key string}` — unwraps to `ErrTaskIgnored`.
- `*PanicError{Value any, Stack []byte}` — unwraps to `ErrTaskPanicked`.

### Panic Recovery

When `fn` panics inside a worker goroutine, `execute` recovers the panic value, records the stack trace via `debug.Stack()`, settles the task as `StatusRejected` with `*PanicError`, decrements `RunningCount`, starts eligible queued tasks, and notifies subscribers.

## Best Practices & Common Pitfalls

- **Cooperative cancellation**: Cancellation and timeouts do not forcibly terminate goroutines. Always watch `ctx.Done()` inside `fn` and exit promptly; otherwise the concurrency slot stays retained and `Idle` remains `false`.
- **Keep wait and execution cancellation distinct**: Canceling a `Task.Wait(ctx)` or `Queue.Wait(ctx, m)` context only stops waiting. Use `Task.Cancel(cause)` or `WithTaskContext(ctx)` to abort the work itself.
- **Mind `Add` precedence**: `Close()` takes precedence over a pre-canceled `WithTaskContext`, which takes precedence over `ConflictIgnore` and `ConflictReplace`.
- **Synchronize `WaitAll` / `Drain` with active tasks**: Both only track tasks that are still active at the moment they are called. A fast task that finishes before `Drain` begins will not appear in `WaitSummary`.
- **Use `errors.Is` and `errors.As`**: Never branch on formatted error strings. Use `errors.Is(err, taskqueue.ErrTaskIgnored)` or `var te *taskqueue.TaskTimeoutError; errors.As(err, &te)` to inspect structured errors.
- **Manage subscriptions explicitly**: Because `Subscribe` does not deduplicate identical callbacks, retain and call the returned `unsubscribe` function when done to avoid leaking listeners.
- **Sort `Snapshot.Tasks` for display**: Do not rely on the ordering of active tasks in `Snapshot.Tasks`.

package taskqueue

import (
	"container/heap"
	"context"
	"fmt"
	"runtime/debug"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

var globalTaskID atomic.Uint64

func nextTaskID() string {
	return strconv.FormatUint(globalTaskID.Add(1), 10)
}

// Queue schedules and executes tasks with configurable concurrency, priority,
// conflict policies, timeouts, and observability. Its zero value is ready for
// use with unlimited concurrency and auto-start enabled.
type Queue struct {
	mu                    sync.Mutex
	concurrency           int
	paused                bool
	closed                bool
	maxHistory            int
	defaultTimeout        time.Duration
	defaultConflictPolicy ConflictPolicy

	nextSeq      uint64
	queued       entryHeap
	active       map[string]*entry
	conflicts    map[string]map[string]*entry
	history      []TaskInfo
	runningCount int

	nextListenerID uint64
	listeners      map[uint64]func(Snapshot)
}

type queueConfig struct {
	concurrency           int
	paused                bool
	maxHistory            int
	defaultTimeout        time.Duration
	defaultConflictPolicy ConflictPolicy
}

// Option configures a Queue passed to New.
type Option func(*queueConfig)

// WithConcurrency sets the maximum number of concurrently executing tasks.
// Values less than or equal to zero mean unlimited concurrency.
func WithConcurrency(n int) Option {
	return func(c *queueConfig) {
		if n < 0 {
			n = 0
		}
		c.concurrency = n
	}
}

// WithAutoStart controls whether the queue starts dispatching tasks immediately.
func WithAutoStart(enabled bool) Option {
	return func(c *queueConfig) {
		c.paused = !enabled
	}
}

// WithMaxHistory sets the maximum number of completed tasks retained in Snapshot.
// Values less than or equal to zero disable history retention.
func WithMaxHistory(n int) Option {
	return func(c *queueConfig) {
		if n < 0 {
			n = 0
		}
		c.maxHistory = n
	}
}

// WithDefaultTimeout sets a default execution timeout measured from task start.
// Values less than or equal to zero disable the default timeout.
func WithDefaultTimeout(d time.Duration) Option {
	return func(c *queueConfig) {
		if d < 0 {
			d = 0
		}
		c.defaultTimeout = d
	}
}

// WithDefaultConflictPolicy sets the default conflict policy applied when a task
// does not specify WithConflictPolicy.
func WithDefaultConflictPolicy(p ConflictPolicy) Option {
	return func(c *queueConfig) {
		c.defaultConflictPolicy = p
	}
}

type taskConfig struct {
	key               string
	name              string
	priority          int
	ctx               context.Context
	timeout           time.Duration
	hasTimeout        bool
	conflictPolicy    ConflictPolicy
	hasConflictPolicy bool
}

// TaskOption configures a task submitted with Add.
type TaskOption func(*taskConfig)

// WithKey sets the task key used for conflict detection and matching.
func WithKey(key string) TaskOption {
	return func(c *taskConfig) {
		c.key = key
	}
}

// WithName sets the task name used for conflict detection fallback and matching.
func WithName(name string) TaskOption {
	return func(c *taskConfig) {
		c.name = name
	}
}

// WithPriority sets the task scheduling priority; higher values run earlier.
// Tasks with equal priority run in FIFO order.
func WithPriority(p int) TaskOption {
	return func(c *taskConfig) {
		c.priority = p
	}
}

// WithTaskContext binds a cancellation context to the task execution itself.
func WithTaskContext(ctx context.Context) TaskOption {
	return func(c *taskConfig) {
		c.ctx = ctx
	}
}

// WithTimeout sets a per-task execution timeout measured from task start.
// Explicitly passing 0 cancels the task with *TaskTimeoutError before invoking fn.
func WithTimeout(d time.Duration) TaskOption {
	return func(c *taskConfig) {
		c.timeout = d
		c.hasTimeout = true
	}
}

// WithConflictPolicy overrides the queue's default conflict policy for this task.
func WithConflictPolicy(p ConflictPolicy) TaskOption {
	return func(c *taskConfig) {
		c.conflictPolicy = p
		c.hasConflictPolicy = true
	}
}

// New creates a Queue configured with opts.
func New(opts ...Option) *Queue {
	var cfg queueConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &Queue{
		concurrency:           cfg.concurrency,
		paused:                cfg.paused,
		maxHistory:            cfg.maxHistory,
		defaultTimeout:        cfg.defaultTimeout,
		defaultConflictPolicy: cfg.defaultConflictPolicy,
	}
}

// Task represents a handle to a task submitted via Add.
type Task[T any] struct {
	queue  *Queue
	entry  *entry
	result T
}

// ID returns the globally unique task identifier.
func (t *Task[T]) ID() string {
	return t.entry.id
}

// Info returns a snapshot of the task's current metadata and state.
func (t *Task[T]) Info() TaskInfo {
	if t.queue == nil {
		return t.entry.snapshotInfo()
	}
	t.queue.mu.Lock()
	info := t.entry.snapshotInfo()
	t.queue.mu.Unlock()
	return info
}

// Wait waits for the task to settle or for ctx to be canceled.
// Canceling ctx only aborts this Wait call and does not cancel the task itself.
func (t *Task[T]) Wait(ctx context.Context) (T, error) {
	var zero T
	if ctx == nil {
		<-t.entry.done
		if t.entry.finalStatus() != StatusFulfilled {
			return zero, t.entry.finalErr()
		}
		return t.result, nil
	}
	select {
	case <-t.entry.done:
		if t.entry.finalStatus() != StatusFulfilled {
			return zero, t.entry.finalErr()
		}
		return t.result, nil
	case <-ctx.Done():
		return zero, context.Cause(ctx)
	}
}

// Cancel cancels the task execution itself with cause (or ErrTaskCanceled if nil).
// It returns false if the task has already settled.
func (t *Task[T]) Cancel(cause error) bool {
	if t.queue == nil {
		return false
	}
	if cause == nil {
		cause = ErrTaskCanceled
	}
	canceled, snap, listeners := t.queue.cancelEntry(t.entry, cause)
	if canceled {
		notifyListeners(snap, listeners)
	}
	return canceled
}

// Add enqueues fn into q and returns a Task handle.
func Add[T any](q *Queue, fn func(ctx context.Context) (T, error), opts ...TaskOption) *Task[T] {
	var cfg taskConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	now := time.Now()
	id := nextTaskID()

	if q == nil {
		e := newSettledEntry(id, &cfg, now, StatusRejected, fmt.Errorf("%w: queue must not be nil", ErrInvalidOption))
		return &Task[T]{entry: e}
	}
	if fn == nil {
		e := newSettledEntry(id, &cfg, now, StatusRejected, fmt.Errorf("%w: task function must not be nil", ErrInvalidOption))
		return &Task[T]{queue: q, entry: e}
	}

	conflictKey := cfg.key
	if conflictKey == "" {
		conflictKey = cfg.name
	}

	e := &entry{
		id:          id,
		name:        cfg.name,
		key:         cfg.key,
		conflictKey: conflictKey,
		priority:    cfg.priority,
		status:      StatusQueued,
		createdAt:   now,
		heapIndex:   -1,
		done:        make(chan struct{}),
		taskCtx:     cfg.ctx,
		timeout:     cfg.timeout,
		hasTimeout:  cfg.hasTimeout,
	}

	task := &Task[T]{
		queue: q,
		entry: e,
	}
	e.run = func(ctx context.Context) (func(), error) {
		res, err := fn(ctx)
		if err != nil {
			return nil, err
		}
		return func() {
			task.result = res
		}, nil
	}

	q.mu.Lock()
	if q.closed {
		e.settleImmediate(StatusRejected, ErrQueueClosed, now)
		q.mu.Unlock()
		return task
	}

	if cfg.ctx != nil && cfg.ctx.Err() != nil {
		e.settleImmediate(StatusCanceled, context.Cause(cfg.ctx), now)
		q.mu.Unlock()
		return task
	}

	policy := q.defaultConflictPolicy
	if cfg.hasConflictPolicy {
		policy = cfg.conflictPolicy
	}
	if conflictKey == "" {
		policy = ConflictAllow
	}

	if policy == ConflictIgnore && len(q.conflicts[conflictKey]) > 0 {
		e.settleImmediate(StatusRejected, &TaskIgnoredError{Name: cfg.name, Key: cfg.key}, now)
		q.mu.Unlock()
		return task
	}

	if policy == ConflictReplace {
		q.cancelConflictLocked(conflictKey, ErrTaskCanceled, now)
	}

	q.nextSeq++
	e.seq = q.nextSeq
	q.ensureMapsLocked()
	q.active[e.id] = e
	if e.conflictKey != "" {
		set := q.conflicts[e.conflictKey]
		if set == nil {
			set = make(map[string]*entry)
			q.conflicts[e.conflictKey] = set
		}
		set[e.id] = e
	}
	heap.Push(&q.queued, e)

	if cfg.ctx != nil {
		e.stopCtxWatch = context.AfterFunc(cfg.ctx, func() {
			canceled, snap, listeners := q.cancelEntry(e, context.Cause(cfg.ctx))
			if canceled {
				notifyListeners(snap, listeners)
			}
		})
	}

	q.pumpLocked()
	snap, listeners := q.snapshotAndListenersLocked()
	q.mu.Unlock()

	notifyListeners(snap, listeners)
	return task
}

// SetConcurrency updates the maximum number of concurrently executing tasks.
// Increasing the limit immediately starts eligible queued tasks; decreasing it
// does not interrupt tasks that are already running.
func (q *Queue) SetConcurrency(n int) {
	if n < 0 {
		n = 0
	}
	q.mu.Lock()
	q.concurrency = n
	q.pumpLocked()
	snap, listeners := q.snapshotAndListenersLocked()
	q.mu.Unlock()
	notifyListeners(snap, listeners)
}

// Pause prevents queued tasks from starting while allowing running tasks to finish.
func (q *Queue) Pause() {
	q.mu.Lock()
	if q.paused {
		q.mu.Unlock()
		return
	}
	q.paused = true
	snap, listeners := q.snapshotAndListenersLocked()
	q.mu.Unlock()
	notifyListeners(snap, listeners)
}

// Resume allows queued tasks to start executing again.
func (q *Queue) Resume() {
	q.mu.Lock()
	if !q.paused {
		q.mu.Unlock()
		return
	}
	q.paused = false
	q.pumpLocked()
	snap, listeners := q.snapshotAndListenersLocked()
	q.mu.Unlock()
	notifyListeners(snap, listeners)
}

// Close rejects subsequent Add calls with ErrQueueClosed while letting already
// queued and running tasks complete.
func (q *Queue) Close() {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	q.closed = true
	snap, listeners := q.snapshotAndListenersLocked()
	q.mu.Unlock()
	notifyListeners(snap, listeners)
}

// Reopen allows new tasks to be submitted after Close.
func (q *Queue) Reopen() {
	q.mu.Lock()
	if !q.closed {
		q.mu.Unlock()
		return
	}
	q.closed = false
	q.pumpLocked()
	snap, listeners := q.snapshotAndListenersLocked()
	q.mu.Unlock()
	notifyListeners(snap, listeners)
}

// Drain closes the queue and waits for all currently active tasks to settle.
func (q *Queue) Drain(ctx context.Context) (WaitSummary, error) {
	q.Close()
	return q.WaitAll(ctx)
}

// Cancel cancels all active tasks matching matcher and returns the number canceled.
func (q *Queue) Cancel(matcher Matcher, cause error) int {
	if matcher == nil {
		return 0
	}
	if cause == nil {
		cause = ErrTaskCanceled
	}
	now := time.Now()
	q.mu.Lock()
	targets := make([]*entry, 0)
	for _, e := range q.active {
		if !e.settled && matcher(e.snapshotInfo()) {
			targets = append(targets, e)
		}
	}
	count := 0
	for _, e := range targets {
		if q.cancelEntryLocked(e, cause, now) {
			count++
		}
	}
	if count == 0 {
		q.mu.Unlock()
		return 0
	}
	snap, listeners := q.snapshotAndListenersLocked()
	q.mu.Unlock()
	notifyListeners(snap, listeners)
	return count
}

// CancelAll cancels all active tasks and returns the number canceled.
func (q *Queue) CancelAll(cause error) int {
	return q.Cancel(func(TaskInfo) bool { return true }, cause)
}

// ClearQueue cancels only queued tasks without interrupting running tasks.
func (q *Queue) ClearQueue(cause error) int {
	if cause == nil {
		cause = ErrTaskCanceled
	}
	now := time.Now()
	q.mu.Lock()
	count := 0
	for q.queued.Len() > 0 {
		popped := heap.Pop(&q.queued)
		e, ok := popped.(*entry)
		if !ok {
			continue
		}
		if q.cancelEntryLocked(e, cause, now) {
			count++
		}
	}
	if count == 0 {
		q.mu.Unlock()
		return 0
	}
	snap, listeners := q.snapshotAndListenersLocked()
	q.mu.Unlock()
	notifyListeners(snap, listeners)
	return count
}

// Wait waits for all currently active tasks matching matcher to settle.
// Tasks added after Wait is called are not included. Canceling ctx aborts only
// this Wait call without canceling any tasks.
func (q *Queue) Wait(ctx context.Context, matcher Matcher) (WaitSummary, error) {
	if matcher == nil {
		return WaitSummary{}, nil
	}
	q.mu.Lock()
	targets := make([]*entry, 0)
	for _, e := range q.active {
		if !e.settled && matcher(e.snapshotInfo()) {
			targets = append(targets, e)
		}
	}
	q.mu.Unlock()

	if len(targets) == 0 {
		return WaitSummary{}, nil
	}

	var summary WaitSummary
	summary.Total = len(targets)

	for _, e := range targets {
		if ctx == nil {
			<-e.done
		} else {
			select {
			case <-e.done:
			case <-ctx.Done():
				return summary, context.Cause(ctx)
			}
		}
		switch e.finalStatus() {
		case StatusFulfilled:
			summary.Fulfilled++
		case StatusRejected:
			summary.Rejected++
		case StatusCanceled:
			summary.Canceled++
		default:
		}
	}
	return summary, nil
}

// WaitAll waits for all currently active tasks to settle.
func (q *Queue) WaitAll(ctx context.Context) (WaitSummary, error) {
	return q.Wait(ctx, func(TaskInfo) bool { return true })
}

// Snapshot returns an immutable copy of the queue's current state.
func (q *Queue) Snapshot() Snapshot {
	q.mu.Lock()
	snap := q.snapshotLocked()
	q.mu.Unlock()
	return snap
}

// Subscribe registers listener to be notified outside the queue lock whenever
// queue state changes. Panics raised by listener are recovered and isolated.
// Calling the returned unsubscribe function stops future notifications.
func (q *Queue) Subscribe(listener func(Snapshot)) (unsubscribe func()) {
	if listener == nil {
		return func() {}
	}
	q.mu.Lock()
	if q.listeners == nil {
		q.listeners = make(map[uint64]func(Snapshot))
	}
	q.nextListenerID++
	id := q.nextListenerID
	q.listeners[id] = listener
	q.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			q.mu.Lock()
			delete(q.listeners, id)
			q.mu.Unlock()
		})
	}
}

func (q *Queue) ensureMapsLocked() {
	if q.active == nil {
		q.active = make(map[string]*entry)
	}
	if q.conflicts == nil {
		q.conflicts = make(map[string]map[string]*entry)
	}
}

func (q *Queue) canStartLocked() bool {
	if q.paused || q.queued.Len() == 0 {
		return false
	}
	if q.concurrency > 0 && q.runningCount >= q.concurrency {
		return false
	}
	return true
}

func (q *Queue) pumpLocked() {
	for q.canStartLocked() {
		popped := heap.Pop(&q.queued)
		e, ok := popped.(*entry)
		if !ok {
			continue
		}
		if e.settled {
			continue
		}
		q.startEntryLocked(e)
	}
}

func (q *Queue) startEntryLocked(e *entry) {
	now := time.Now()
	if e.stopCtxWatch != nil {
		e.stopCtxWatch()
		e.stopCtxWatch = nil
	}

	if e.taskCtx != nil && e.taskCtx.Err() != nil {
		q.settleEntryLocked(e, StatusCanceled, context.Cause(e.taskCtx), now)
		return
	}

	timeout := q.defaultTimeout
	hasTimeout := q.defaultTimeout > 0
	if e.hasTimeout {
		timeout = e.timeout
		hasTimeout = true
	}

	if hasTimeout && timeout == 0 {
		q.settleEntryLocked(e, StatusCanceled, &TaskTimeoutError{Timeout: 0}, now)
		return
	}

	parent := e.taskCtx
	if parent == nil {
		parent = context.Background()
	}
	runCtx, cancelFn := context.WithCancelCause(parent)

	e.status = StatusRunning
	e.startedAt = now
	e.cancelFn = cancelFn
	// Slot retention: runningCount is decremented only when the worker goroutine returns.
	q.runningCount++

	var timeoutTimer *time.Timer
	if hasTimeout && timeout > 0 {
		timeoutErr := &TaskTimeoutError{Timeout: timeout}
		timeoutTimer = time.AfterFunc(timeout, func() {
			canceled, snap, listeners := q.cancelEntry(e, timeoutErr)
			if canceled {
				notifyListeners(snap, listeners)
			}
		})
	}

	var stopParentWatch func() bool
	if e.taskCtx != nil {
		stopParentWatch = context.AfterFunc(e.taskCtx, func() {
			canceled, snap, listeners := q.cancelEntry(e, context.Cause(e.taskCtx))
			if canceled {
				notifyListeners(snap, listeners)
			}
		})
	}

	go q.execute(e, runCtx, cancelFn, timeoutTimer, stopParentWatch)
}

func (q *Queue) execute(
	e *entry,
	runCtx context.Context,
	cancelFn context.CancelCauseFunc,
	timeoutTimer *time.Timer,
	stopParentWatch func() bool,
) {
	var (
		status = StatusFulfilled
		runErr error
		commit func()
	)

	//nolint:contextcheck // starts independent queued tasks using each task's own taskCtx
	defer func() {
		if timeoutTimer != nil {
			timeoutTimer.Stop()
		}
		if stopParentWatch != nil {
			stopParentWatch()
		}
		cancelFn(nil)

		if r := recover(); r != nil {
			status = StatusRejected
			runErr = &PanicError{
				Value: r,
				Stack: debug.Stack(),
			}
		}

		now := time.Now()
		q.mu.Lock()
		if !e.settled {
			if status == StatusFulfilled && commit != nil {
				commit()
			}
			q.settleEntryLocked(e, status, runErr, now)
		}
		q.runningCount--
		q.pumpLocked()
		snap, listeners := q.snapshotAndListenersLocked()
		q.mu.Unlock()

		notifyListeners(snap, listeners)
	}()

	var err error
	commit, err = e.run(runCtx)
	if err != nil {
		status = StatusRejected
		runErr = err
	}
}

func (q *Queue) cancelConflictLocked(conflictKey string, cause error, now time.Time) {
	set := q.conflicts[conflictKey]
	if len(set) == 0 {
		return
	}
	targets := make([]*entry, 0, len(set))
	for _, e := range set {
		targets = append(targets, e)
	}
	for _, e := range targets {
		q.cancelEntryLocked(e, cause, now)
	}
}

func (q *Queue) cancelEntry(e *entry, cause error) (bool, Snapshot, []func(Snapshot)) {
	now := time.Now()
	q.mu.Lock()
	canceled := q.cancelEntryLocked(e, cause, now)
	if !canceled {
		q.mu.Unlock()
		return false, Snapshot{}, nil
	}
	snap, listeners := q.snapshotAndListenersLocked()
	q.mu.Unlock()
	return true, snap, listeners
}

func (q *Queue) cancelEntryLocked(e *entry, cause error, now time.Time) bool {
	if e.settled {
		return false
	}
	if e.stopCtxWatch != nil {
		e.stopCtxWatch()
		e.stopCtxWatch = nil
	}
	if e.heapIndex >= 0 {
		heap.Remove(&q.queued, e.heapIndex)
	}
	cancelFn := e.cancelFn
	q.settleEntryLocked(e, StatusCanceled, cause, now)
	if cancelFn != nil {
		cancelFn(cause)
	}
	return true
}

func (q *Queue) settleEntryLocked(e *entry, status Status, err error, now time.Time) {
	e.status = status
	e.err = err
	e.finishedAt = now
	e.settled = true
	e.cancelFn = nil
	if e.stopCtxWatch != nil {
		e.stopCtxWatch()
		e.stopCtxWatch = nil
	}
	delete(q.active, e.id)
	if e.conflictKey != "" {
		if set := q.conflicts[e.conflictKey]; set != nil {
			delete(set, e.id)
			if len(set) == 0 {
				delete(q.conflicts, e.conflictKey)
			}
		}
	}
	if q.maxHistory > 0 {
		q.history = append(q.history, e.snapshotInfo())
		if len(q.history) > q.maxHistory {
			copy(q.history, q.history[len(q.history)-q.maxHistory:])
			q.history = q.history[:q.maxHistory]
		}
	}
	e.finalSt.Store(int64(status))
	if err != nil {
		e.finalErrVal.Store(&err)
	}
	close(e.done)
}

func (q *Queue) snapshotLocked() Snapshot {
	tasks := make([]TaskInfo, 0, len(q.history)+len(q.active))
	tasks = append(tasks, q.history...)
	for _, e := range q.active {
		tasks = append(tasks, e.snapshotInfo())
	}
	return Snapshot{
		Tasks:        tasks,
		QueuedCount:  q.queued.Len(),
		RunningCount: q.runningCount,
		Paused:       q.paused,
		Closed:       q.closed,
		Idle:         q.queued.Len() == 0 && q.runningCount == 0,
	}
}

func (q *Queue) snapshotAndListenersLocked() (Snapshot, []func(Snapshot)) {
	if len(q.listeners) == 0 {
		return Snapshot{}, nil
	}
	snap := q.snapshotLocked()
	listeners := make([]func(Snapshot), 0, len(q.listeners))
	for _, fn := range q.listeners {
		listeners = append(listeners, fn)
	}
	return snap, listeners
}

func notifyListeners(snap Snapshot, listeners []func(Snapshot)) {
	for _, fn := range listeners {
		invokeListener(fn, snap)
	}
}

func invokeListener(fn func(Snapshot), snap Snapshot) {
	defer func() {
		_ = recover()
	}()
	fn(snap)
}

type entry struct {
	id          string
	name        string
	key         string
	conflictKey string
	priority    int
	seq         uint64

	status     Status
	createdAt  time.Time
	startedAt  time.Time
	finishedAt time.Time
	err        error
	settled    bool

	heapIndex    int
	done         chan struct{}
	taskCtx      context.Context
	timeout      time.Duration
	hasTimeout   bool
	run          func(ctx context.Context) (func(), error)
	cancelFn     context.CancelCauseFunc
	stopCtxWatch func() bool

	finalSt     atomic.Int64
	finalErrVal atomic.Pointer[error]
}

func (e *entry) settleImmediate(status Status, err error, now time.Time) {
	e.status = status
	e.err = err
	e.settled = true
	e.finishedAt = now
	e.finalSt.Store(int64(status))
	if err != nil {
		e.finalErrVal.Store(&err)
	}
	close(e.done)
}

func newSettledEntry(id string, cfg *taskConfig, now time.Time, status Status, err error) *entry {
	e := &entry{
		id:         id,
		name:       cfg.name,
		key:        cfg.key,
		priority:   cfg.priority,
		status:     status,
		createdAt:  now,
		finishedAt: now,
		err:        err,
		settled:    true,
		heapIndex:  -1,
		done:       make(chan struct{}),
	}
	e.finalSt.Store(int64(status))
	if err != nil {
		e.finalErrVal.Store(&err)
	}
	close(e.done)
	return e
}

func (e *entry) snapshotInfo() TaskInfo {
	return TaskInfo{
		ID:         e.id,
		Name:       e.name,
		Key:        e.key,
		Priority:   e.priority,
		Status:     e.status,
		CreatedAt:  e.createdAt,
		StartedAt:  e.startedAt,
		FinishedAt: e.finishedAt,
		Err:        e.err,
	}
}

func (e *entry) finalStatus() Status {
	return Status(e.finalSt.Load())
}

func (e *entry) finalErr() error {
	p := e.finalErrVal.Load()
	if p == nil {
		return nil
	}
	return *p
}

type entryHeap []*entry

func (h entryHeap) Len() int { return len(h) }

func (h entryHeap) Less(i, j int) bool {
	if h[i] == nil || h[j] == nil {
		return false
	}
	if h[i].priority != h[j].priority {
		return h[i].priority > h[j].priority
	}
	return h[i].seq < h[j].seq
}

func (h entryHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	if h[i] != nil {
		h[i].heapIndex = i
	}
	if h[j] != nil {
		h[j].heapIndex = j
	}
}

func (h *entryHeap) Push(x any) {
	e, ok := x.(*entry)
	if !ok {
		return
	}
	e.heapIndex = len(*h)
	*h = append(*h, e)
}

func (h *entryHeap) Pop() any {
	old := *h
	n := len(old)
	e := old[n-1]
	old[n-1] = nil
	if e != nil {
		e.heapIndex = -1
	}
	*h = old[:n-1]
	return e
}

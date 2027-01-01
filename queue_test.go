package taskqueue_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tai-kun/taskqueue"
)

const defaultWaitTimeout = 2 * time.Second

//declscope:shared
func waitForCondition(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(defaultWaitTimeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", desc)
		}
		time.Sleep(time.Millisecond)
	}
}

//declscope:shared
func waitRecv[T any](t *testing.T, ch <-chan T, timeout time.Duration, desc string) T {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case v := <-ch:
		return v
	case <-timer.C:
		var zero T
		t.Fatalf("timed out waiting for %s", desc)
		return zero
	}
}

func TestZeroValueQueue(t *testing.T) {
	// Arrange
	var q taskqueue.Queue

	// Act
	task := taskqueue.Add(&q, func(_ context.Context) (string, error) {
		return "ok", nil
	})
	got, err := task.Wait(context.Background())

	// Assert
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != "ok" {
		t.Fatalf("got %q, want %q", got, "ok")
	}
	snap := q.Snapshot()
	if !snap.Idle || snap.QueuedCount != 0 || snap.RunningCount != 0 || snap.Paused || snap.Closed {
		t.Fatalf("unexpected final snapshot: %+v", snap)
	}
}

func TestAddInvalidInputs(t *testing.T) {
	// Arrange
	q := taskqueue.New()

	// Act
	nilQueueTask := taskqueue.Add[int](nil, func(_ context.Context) (int, error) { return 1, nil })
	_, nilQueueErr := nilQueueTask.Wait(context.Background())

	nilFnTask := taskqueue.Add[int](q, nil, taskqueue.WithName("nil-fn"))
	_, nilFnErr := nilFnTask.Wait(context.Background())

	// Assert
	if !errors.Is(nilQueueErr, taskqueue.ErrInvalidOption) {
		t.Fatalf("nil queue err = %v, want ErrInvalidOption", nilQueueErr)
	}
	if nilQueueTask.Info().Status != taskqueue.StatusRejected {
		t.Fatalf("nil queue status = %v, want rejected", nilQueueTask.Info().Status)
	}
	if !errors.Is(nilFnErr, taskqueue.ErrInvalidOption) {
		t.Fatalf("nil fn err = %v, want ErrInvalidOption", nilFnErr)
	}
	if nilFnTask.Info().Status != taskqueue.StatusRejected {
		t.Fatalf("nil fn status = %v, want rejected", nilFnTask.Info().Status)
	}
}

func TestConcurrencyLimitBoundaries(t *testing.T) {
	// Arrange
	const limit = 3
	q := taskqueue.New(taskqueue.WithConcurrency(limit))
	release := make(chan struct{})
	var (
		current atomic.Int64
		maxSeen atomic.Int64
		started atomic.Int64
	)
	startedCh := make(chan struct{}, limit+1)

	runTask := func(_ context.Context) (int, error) {
		cur := current.Add(1)
		for {
			prev := maxSeen.Load()
			if cur <= prev || maxSeen.CompareAndSwap(prev, cur) {
				break
			}
		}
		started.Add(1)
		startedCh <- struct{}{}
		<-release
		current.Add(-1)
		return 1, nil
	}

	// Act: limit - 1
	tasks := make([]*taskqueue.Task[int], 0, limit+1)
	for range limit - 1 {
		tasks = append(tasks, taskqueue.Add(q, runTask))
	}
	for range limit - 1 {
		waitRecv(t, startedCh, 2*time.Second, "initial limit-1 task start")
	}

	// Assert: limit - 1
	if snap := q.Snapshot(); snap.RunningCount != limit-1 || snap.QueuedCount != 0 {
		t.Fatalf("at limit-1 snapshot = %+v, want running=%d queued=0", snap, limit-1)
	}

	// Act: limit
	tasks = append(tasks, taskqueue.Add(q, runTask))
	waitRecv(t, startedCh, 2*time.Second, "limit task start")

	// Assert: limit
	if snap := q.Snapshot(); snap.RunningCount != limit || snap.QueuedCount != 0 {
		t.Fatalf("at limit snapshot = %+v, want running=%d queued=0", snap, limit)
	}

	// Act: limit + 1
	tasks = append(tasks, taskqueue.Add(q, runTask))

	// Assert: limit + 1 stays queued
	if snap := q.Snapshot(); snap.RunningCount != limit || snap.QueuedCount != 1 {
		t.Fatalf("at limit+1 snapshot = %+v, want running=%d queued=1", snap, limit)
	}

	close(release)
	for _, task := range tasks {
		if _, err := task.Wait(context.Background()); err != nil {
			t.Fatalf("task failed: %v", err)
		}
	}
	if maxSeen.Load() > limit {
		t.Fatalf("max concurrent = %d, exceeded limit %d", maxSeen.Load(), limit)
	}
	if started.Load() != limit+1 {
		t.Fatalf("started = %d, want %d", started.Load(), limit+1)
	}
}

func TestSetConcurrencyDynamicResize(t *testing.T) {
	// Arrange
	q := taskqueue.New(taskqueue.WithConcurrency(1))
	startedCh := make(chan int, 5)
	releases := make([]chan struct{}, 4)
	for i := range releases {
		releases[i] = make(chan struct{})
	}
	var (
		current atomic.Int64
		maxSeen atomic.Int64
	)

	makeTask := func(idx int) func(context.Context) (int, error) {
		return func(_ context.Context) (int, error) {
			cur := current.Add(1)
			for {
				prev := maxSeen.Load()
				if cur <= prev || maxSeen.CompareAndSwap(prev, cur) {
					break
				}
			}
			startedCh <- idx
			<-releases[idx]
			current.Add(-1)
			return idx, nil
		}
	}

	t0 := taskqueue.Add(q, makeTask(0))
	t1 := taskqueue.Add(q, makeTask(1))
	t2 := taskqueue.Add(q, makeTask(2))
	t3 := taskqueue.Add(q, makeTask(3))

	if got := waitRecv(t, startedCh, 2*time.Second, "task 0 start"); got != 0 {
		t.Fatalf("first started = %d, want 0", got)
	}

	// Act: increase concurrency from 1 to 3
	q.SetConcurrency(3)

	// Assert: tasks 1 and 2 start immediately without waiting for task 0
	gotSet := map[int]bool{
		waitRecv(t, startedCh, 2*time.Second, "task after increase 1"): true,
		waitRecv(t, startedCh, 2*time.Second, "task after increase 2"): true,
	}
	if !gotSet[1] || !gotSet[2] {
		t.Fatalf("started after increase = %v, want {1, 2}", gotSet)
	}
	if snap := q.Snapshot(); snap.RunningCount != 3 || snap.QueuedCount != 1 {
		t.Fatalf("snapshot after increase = %+v, want running=3 queued=1", snap)
	}

	// Act: decrease concurrency from 3 to 1 while 3 tasks are running
	q.SetConcurrency(1)

	// Assert: running tasks are not interrupted
	if t0.Info().Status != taskqueue.StatusRunning || t1.Info().Status != taskqueue.StatusRunning || t2.Info().Status != taskqueue.StatusRunning {
		t.Fatalf("running tasks were interrupted on decrease")
	}

	// Act: finish task 0; still 2 running >= limit 1, so task 3 must remain queued
	close(releases[0])
	if _, err := t0.Wait(context.Background()); err != nil {
		t.Fatalf("t0 err = %v", err)
	}
	waitForCondition(t, "running count drops to 2", func() bool {
		return q.Snapshot().RunningCount == 2
	})
	if snap := q.Snapshot(); snap.QueuedCount != 1 {
		t.Fatalf("snapshot after t0 finished = %+v, want queued=1 (new starts suppressed)", snap)
	}

	// Act: finish task 1; still 1 running == limit 1, so task 3 must remain queued
	close(releases[1])
	if _, err := t1.Wait(context.Background()); err != nil {
		t.Fatalf("t1 err = %v", err)
	}
	waitForCondition(t, "running count drops to 1", func() bool {
		return q.Snapshot().RunningCount == 1
	})
	if snap := q.Snapshot(); snap.QueuedCount != 1 {
		t.Fatalf("snapshot after t1 finished = %+v, want queued=1", snap)
	}

	// Act: finish task 2; now running drops to 0 < limit 1, so task 3 starts
	close(releases[2])
	if _, err := t2.Wait(context.Background()); err != nil {
		t.Fatalf("t2 err = %v", err)
	}
	if got := waitRecv(t, startedCh, 2*time.Second, "task 3 start"); got != 3 {
		t.Fatalf("started after t2 = %d, want 3", got)
	}
	close(releases[3])
	if _, err := t3.Wait(context.Background()); err != nil {
		t.Fatalf("t3 err = %v", err)
	}
	if maxSeen.Load() != 3 {
		t.Fatalf("maxSeen = %d, want 3", maxSeen.Load())
	}
}

func TestPriorityOrderingFIFOAndMiddleCancel(t *testing.T) {
	// Arrange
	q := taskqueue.New(taskqueue.WithConcurrency(1), taskqueue.WithAutoStart(false))
	var (
		mu    sync.Mutex
		order []string
	)
	record := func(label string) func(context.Context) (string, error) {
		return func(_ context.Context) (string, error) {
			mu.Lock()
			order = append(order, label)
			mu.Unlock()
			return label, nil
		}
	}

	taskqueue.Add(q, record("p0-1"), taskqueue.WithPriority(0))
	taskqueue.Add(q, record("p10-1"), taskqueue.WithPriority(10))
	midCancel := taskqueue.Add(q, record("p5-cancel"), taskqueue.WithPriority(5))
	taskqueue.Add(q, record("p10-2"), taskqueue.WithPriority(10))
	taskqueue.Add(q, record("p5-1"), taskqueue.WithPriority(5))
	taskqueue.Add(q, record("p-1"), taskqueue.WithPriority(-1))
	taskqueue.Add(q, record("p5-2"), taskqueue.WithPriority(5))
	taskqueue.Add(q, record("p0-2"), taskqueue.WithPriority(0))

	// Act: cancel a middle-priority element before starting
	if !midCancel.Cancel(nil) {
		t.Fatalf("expected middle task cancel to succeed")
	}
	q.Resume()
	summary, err := q.WaitAll(context.Background())

	// Assert
	if err != nil {
		t.Fatalf("WaitAll err = %v", err)
	}
	if summary.Total != 7 || summary.Fulfilled != 7 || summary.Canceled != 0 || summary.Rejected != 0 {
		t.Fatalf("summary = %+v, want total=7 fulfilled=7", summary)
	}
	want := []string{"p10-1", "p10-2", "p5-1", "p5-2", "p0-1", "p0-2", "p-1"}
	mu.Lock()
	defer mu.Unlock()
	if len(order) != len(want) {
		t.Fatalf("order = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order[%d] = %q, want %q (full=%v)", i, order[i], want[i], order)
		}
	}
}

func TestAutoStartFalsePauseResumeIdempotency(t *testing.T) {
	// Arrange
	q := taskqueue.New(taskqueue.WithConcurrency(2), taskqueue.WithAutoStart(false))
	var notifications atomic.Int64
	unsub := q.Subscribe(func(taskqueue.Snapshot) {
		notifications.Add(1)
	})
	defer unsub()

	// Assert initial paused state
	if snap := q.Snapshot(); !snap.Paused || !snap.Idle {
		t.Fatalf("initial snapshot = %+v, want paused=true idle=true", snap)
	}

	// Act: redundant Pause calls should be idempotent
	q.Pause()
	q.Pause()
	if notifications.Load() != 0 {
		t.Fatalf("idempotent Pause triggered %d notifications, want 0", notifications.Load())
	}

	var ran atomic.Bool
	task := taskqueue.Add(q, func(_ context.Context) (string, error) {
		ran.Store(true)
		return "done", nil
	})

	// Assert task stays queued while paused
	if snap := q.Snapshot(); snap.QueuedCount != 1 || snap.RunningCount != 0 || !snap.Paused {
		t.Fatalf("queued while paused snapshot = %+v", snap)
	}
	if ran.Load() {
		t.Fatalf("task executed while queue was paused")
	}

	// Act: Resume starts the task; second Resume is idempotent
	beforeResume := notifications.Load()
	q.Resume()
	afterFirstResume := notifications.Load()
	q.Resume()
	if afterFirstResume <= beforeResume {
		t.Fatalf("Resume did not notify listeners")
	}

	got, err := task.Wait(context.Background())

	// Assert
	if err != nil {
		t.Fatalf("task err = %v", err)
	}
	if got != "done" || !ran.Load() {
		t.Fatalf("got=%q ran=%v, want done/true", got, ran.Load())
	}
}

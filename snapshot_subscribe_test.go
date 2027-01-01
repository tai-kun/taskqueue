package taskqueue_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tai-kun/taskqueue"
)

func TestSnapshotImmutabilityAndCounts(t *testing.T) {
	// Arrange
	q := taskqueue.New(taskqueue.WithConcurrency(1), taskqueue.WithAutoStart(false), taskqueue.WithMaxHistory(5))
	taskqueue.Add(q, func(_ context.Context) (string, error) { return "ok", nil }, taskqueue.WithKey("k1"))
	taskqueue.Add(q, func(_ context.Context) (string, error) { return "ok", nil }, taskqueue.WithKey("k2"))

	// Act: mutate returned snapshot slice
	snap := q.Snapshot()
	if snap.QueuedCount != 2 || snap.RunningCount != 0 || snap.Idle || !snap.Paused || snap.Closed {
		t.Fatalf("unexpected paused snapshot: %+v", snap)
	}
	if len(snap.Tasks) != 2 {
		t.Fatalf("len(snap.Tasks) = %d, want 2", len(snap.Tasks))
	}
	const mutatedMarker = "mutated"
	snap.Tasks[0].Key = mutatedMarker
	snap.Tasks[0].Name = mutatedMarker
	snap.Tasks = snap.Tasks[:0]

	// Assert: internal state unaffected
	fresh := q.Snapshot()
	if len(fresh.Tasks) != 2 {
		t.Fatalf("fresh len(Tasks) = %d, want 2", len(fresh.Tasks))
	}
	for _, info := range fresh.Tasks {
		if info.Key == mutatedMarker || info.Name == mutatedMarker {
			t.Fatalf("mutating snapshot affected internal state: %+v", info)
		}
	}
}

func TestMaxHistoryCompletionOrderEviction(t *testing.T) {
	// Arrange
	const maxHistory = 3
	q := taskqueue.New(taskqueue.WithConcurrency(5), taskqueue.WithMaxHistory(maxHistory))
	keys := []string{"t1", "t2", "t3", "t4", "t5"}
	releases := make(map[string]chan struct{}, len(keys))
	started := make(map[string]chan struct{}, len(keys))
	for _, k := range keys {
		releases[k] = make(chan struct{})
		started[k] = make(chan struct{})
	}
	tasks := make(map[string]*taskqueue.Task[string], len(keys))

	for _, k := range keys {
		key := k
		startCh := started[key]
		relCh := releases[key]
		tasks[k] = taskqueue.Add(q, func(_ context.Context) (string, error) {
			close(startCh)
			<-relCh
			return key, nil
		}, taskqueue.WithKey(key))
	}
	for _, k := range keys {
		waitRecv(t, started[k], 2*time.Second, "start "+k)
	}

	// Act: complete in custom order t3, t1, t5, t2, t4
	completionOrder := []string{"t3", "t1", "t5", "t2", "t4"}
	for _, k := range completionOrder {
		close(releases[k])
		if _, err := tasks[k].Wait(context.Background()); err != nil {
			t.Fatalf("%s err = %v", k, err)
		}
	}

	// Assert: only the last 3 completed tasks remain in completion order
	snap := q.Snapshot()
	if len(snap.Tasks) != maxHistory {
		t.Fatalf("len(snap.Tasks) = %d, want %d", len(snap.Tasks), maxHistory)
	}
	want := []string{"t5", "t2", "t4"}
	for i, key := range want {
		if snap.Tasks[i].Key != key {
			t.Fatalf("history[%d] = %q, want %q (full=%+v)", i, snap.Tasks[i].Key, key, snap.Tasks)
		}
	}
}

func TestSubscribeReentrancyPanicIsolationAndUnsubscribe(t *testing.T) {
	// Arrange
	q := taskqueue.New(taskqueue.WithAutoStart(false))
	var (
		panickerCalls atomic.Int64
		healthyCalls  atomic.Int64
		reentrantOK   atomic.Bool
		cancelOnce    atomic.Bool
	)

	unsubPanic := q.Subscribe(func(taskqueue.Snapshot) {
		panickerCalls.Add(1)
		panic("listener boom")
	})
	unsubHealthy := q.Subscribe(func(snap taskqueue.Snapshot) {
		healthyCalls.Add(1)
		_ = q.Snapshot()
		reentrantOK.Store(true)
		if snap.QueuedCount > 0 && cancelOnce.CompareAndSwap(false, true) {
			q.Cancel(taskqueue.MatchKey("cancel-from-listener"), nil)
		}
	})

	// Act: nil subscriber should return a safe no-op unsubscribe
	nilUnsub := q.Subscribe(nil)
	nilUnsub()

	// Act: trigger state change that calls both panicking and healthy listeners
	task := taskqueue.Add(q, func(_ context.Context) (int, error) { return 1, nil }, taskqueue.WithKey("cancel-from-listener"))
	_, _ = task.Wait(context.Background())

	// Assert: panic was isolated, healthy listener ran without deadlock and canceled the task
	if panickerCalls.Load() == 0 {
		t.Fatalf("expected panicking listener to be invoked")
	}
	if healthyCalls.Load() == 0 || !reentrantOK.Load() {
		t.Fatalf("healthy listener did not run reentrantly: calls=%d reentrant=%v", healthyCalls.Load(), reentrantOK.Load())
	}
	if task.Info().Status != taskqueue.StatusCanceled {
		t.Fatalf("task status = %v, want canceled by listener", task.Info().Status)
	}

	// Act: unsubscribe (idempotent) and trigger another state change
	unsubPanic()
	unsubPanic()
	unsubHealthy()
	unsubHealthy()
	beforePanic := panickerCalls.Load()
	beforeHealthy := healthyCalls.Load()

	q.Resume()
	q.Pause()

	// Assert: no notifications after unsubscribe
	if panickerCalls.Load() != beforePanic || healthyCalls.Load() != beforeHealthy {
		t.Fatalf("listeners notified after unsubscribe: panic %d->%d healthy %d->%d",
			beforePanic, panickerCalls.Load(), beforeHealthy, healthyCalls.Load())
	}
}

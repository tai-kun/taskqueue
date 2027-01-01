package taskqueue_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tai-kun/taskqueue"
)

func TestPanicRecoveryReleasesSlotAndContinues(t *testing.T) {
	// Arrange
	q := taskqueue.New(taskqueue.WithConcurrency(1))

	// Act
	panicTask := taskqueue.Add(q, func(_ context.Context) (string, error) {
		panic("unexpected failure")
	}, taskqueue.WithKey("panicker"))
	_, panicErr := panicTask.Wait(context.Background())

	nextTask := taskqueue.Add(q, func(_ context.Context) (string, error) {
		return "recovered", nil
	}, taskqueue.WithKey("after-panic"))
	nextVal, nextErr := nextTask.Wait(context.Background())

	// Assert
	if !errors.Is(panicErr, taskqueue.ErrTaskPanicked) {
		t.Fatalf("panicErr = %v, want ErrTaskPanicked", panicErr)
	}
	var pe *taskqueue.PanicError
	if !errors.As(panicErr, &pe) {
		t.Fatalf("panicErr = %T, want *PanicError", panicErr)
	}
	if pe.Value != "unexpected failure" {
		t.Fatalf("pe.Value = %v, want unexpected failure", pe.Value)
	}
	if len(pe.Stack) == 0 {
		t.Fatalf("expected non-empty stack trace in PanicError")
	}
	if panicTask.Info().Status != taskqueue.StatusRejected {
		t.Fatalf("panic task status = %v, want rejected", panicTask.Info().Status)
	}
	if nextErr != nil || nextVal != "recovered" {
		t.Fatalf("nextTask = (%q, %v), want (recovered, nil)", nextVal, nextErr)
	}
	if !q.Snapshot().Idle {
		t.Fatalf("expected queue to be idle after recovery")
	}
}

func TestHighConcurrencyStressAndNoGoroutineLeak(t *testing.T) {
	// Arrange
	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()

	q := taskqueue.New(taskqueue.WithConcurrency(8), taskqueue.WithMaxHistory(32))
	unsub := q.Subscribe(func(snap taskqueue.Snapshot) {
		_ = snap.QueuedCount
		_ = snap.RunningCount
	})
	defer unsub()

	const (
		workers       = 12
		tasksPerWork  = 30
		totalExpected = workers * tasksPerWork
	)
	var (
		wg        sync.WaitGroup
		fulfilled atomic.Int64
		canceled  atomic.Int64
		rejected  atomic.Int64
	)

	// Act
	for w := range workers {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := range tasksPerWork {
				key := fmt.Sprintf("k-%d", (workerID+i)%10)
				policy := taskqueue.ConflictAllow
				switch i % 6 {
				case 0:
					policy = taskqueue.ConflictReplace
				case 1:
					policy = taskqueue.ConflictIgnore
				}
				opts := []taskqueue.TaskOption{
					taskqueue.WithKey(key),
					taskqueue.WithPriority(i % 5),
					taskqueue.WithConflictPolicy(policy),
				}
				task := taskqueue.Add(q, func(ctx context.Context) (int, error) {
					if i%11 == 0 {
						panic("stress panic")
					}
					if i%7 == 0 {
						return 0, errors.New("stress err")
					}
					select {
					case <-ctx.Done():
						return 0, context.Cause(ctx)
					default:
						return workerID*100 + i, nil
					}
				}, opts...)
				if i%9 == 0 {
					task.Cancel(errors.New("manual cancel"))
				}
				_, err := task.Wait(context.Background())
				switch {
				case err == nil:
					fulfilled.Add(1)
				case errors.Is(err, taskqueue.ErrTaskCanceled):
					canceled.Add(1)
				default:
					rejected.Add(1)
				}
			}
		}(w)
	}
	wg.Wait()

	// Assert
	if _, err := q.WaitAll(context.Background()); err != nil {
		t.Fatalf("WaitAll err = %v", err)
	}
	if total := fulfilled.Load() + canceled.Load() + rejected.Load(); total != totalExpected {
		t.Fatalf("total settled = %d, want %d", total, totalExpected)
	}
	waitForCondition(t, "queue becomes idle after stress", func() bool {
		snap := q.Snapshot()
		return snap.Idle && snap.QueuedCount == 0 && snap.RunningCount == 0
	})
	if len(q.Snapshot().Tasks) > 32 {
		t.Fatalf("history exceeded maxHistory=32: %d", len(q.Snapshot().Tasks))
	}

	unsub()
	waitForCondition(t, "goroutines return to baseline", func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= baseGoroutines+4
	})
}

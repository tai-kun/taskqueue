package taskqueue_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tai-kun/taskqueue"
)

func TestWaitCancelDoesNotCancelTask(t *testing.T) {
	// Arrange
	q := taskqueue.New(taskqueue.WithConcurrency(1))
	started := make(chan struct{})
	release := make(chan struct{})
	var ctxCanceledInTask atomic.Bool

	task := taskqueue.Add(q, func(ctx context.Context) (string, error) {
		close(started)
		<-release
		ctxCanceledInTask.Store(ctx.Err() != nil)
		return "completed", nil
	})
	waitRecv(t, started, 2*time.Second, "task start")

	waitCtx, cancelWait := context.WithCancelCause(context.Background())
	waitCause := errors.New("stop waiting")
	cancelWait(waitCause)

	// Act
	_, waitErr := task.Wait(waitCtx)

	// Assert
	if !errors.Is(waitErr, waitCause) {
		t.Fatalf("Wait err = %v, want %v", waitErr, waitCause)
	}
	if task.Info().Status != taskqueue.StatusRunning {
		t.Fatalf("task status = %v, want running", task.Info().Status)
	}

	close(release)
	got, err := task.Wait(context.Background())
	if err != nil {
		t.Fatalf("final Wait err = %v", err)
	}
	if got != "completed" {
		t.Fatalf("got = %q, want completed", got)
	}
	if ctxCanceledInTask.Load() {
		t.Fatalf("task execution ctx was unexpectedly canceled by Wait ctx")
	}
}

func TestQueueWaitAndWaitAllCancelDoNotCancelTasks(t *testing.T) {
	// Arrange
	q := taskqueue.New(taskqueue.WithConcurrency(2))
	started := make(chan struct{}, 2)
	release := make(chan struct{})

	t1 := taskqueue.Add(q, func(ctx context.Context) (string, error) {
		started <- struct{}{}
		<-release
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "t1", nil
	}, taskqueue.WithKey("alpha"))
	t2 := taskqueue.Add(q, func(ctx context.Context) (string, error) {
		started <- struct{}{}
		<-release
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "t2", nil
	}, taskqueue.WithKey("beta"))

	waitRecv(t, started, 2*time.Second, "first task start")
	waitRecv(t, started, 2*time.Second, "second task start")

	waitCtx1, cancel1 := context.WithCancel(context.Background())
	cancel1()

	// Act
	_, waitErr := q.Wait(waitCtx1, taskqueue.MatchKey("alpha"))
	_, waitAllErr := q.WaitAll(waitCtx1)

	// Assert
	if !errors.Is(waitErr, context.Canceled) {
		t.Fatalf("q.Wait err = %v, want context.Canceled", waitErr)
	}
	if !errors.Is(waitAllErr, context.Canceled) {
		t.Fatalf("q.WaitAll err = %v, want context.Canceled", waitAllErr)
	}
	if t1.Info().Status != taskqueue.StatusRunning || t2.Info().Status != taskqueue.StatusRunning {
		t.Fatalf("tasks were canceled by q.Wait/WaitAll ctx")
	}

	close(release)
	summary, err := q.WaitAll(context.Background())
	if err != nil {
		t.Fatalf("final WaitAll err = %v", err)
	}
	if summary.Total != 2 || summary.Fulfilled != 2 {
		t.Fatalf("summary = %+v, want total=2 fulfilled=2", summary)
	}
}

func TestExecutionCancelMechanisms(t *testing.T) {
	t.Run("task.Cancel default and custom cause", func(t *testing.T) {
		// Arrange
		q := taskqueue.New(taskqueue.WithAutoStart(false))
		var ran atomic.Bool
		tDefault := taskqueue.Add(q, func(_ context.Context) (int, error) {
			ran.Store(true)
			return 0, nil
		})
		tCustom := taskqueue.Add(q, func(_ context.Context) (int, error) {
			ran.Store(true)
			return 0, nil
		})
		customCause := errors.New("custom cancel")

		// Act
		ok1 := tDefault.Cancel(nil)
		ok2 := tCustom.Cancel(customCause)
		okAgain := tDefault.Cancel(customCause)
		_, err1 := tDefault.Wait(context.Background())
		_, err2 := tCustom.Wait(context.Background())
		q.Resume()

		// Assert
		if !ok1 || !ok2 || okAgain {
			t.Fatalf("cancel results = (%v, %v, %v), want (true, true, false)", ok1, ok2, okAgain)
		}
		if !errors.Is(err1, taskqueue.ErrTaskCanceled) {
			t.Fatalf("default cancel err = %v, want ErrTaskCanceled", err1)
		}
		if !errors.Is(err2, customCause) {
			t.Fatalf("custom cancel err = %v, want %v", err2, customCause)
		}
		if ran.Load() {
			t.Fatalf("canceled queued task executed fn")
		}
	})

	t.Run("WithTaskContext cancels queued and running tasks", func(t *testing.T) {
		// Arrange
		q := taskqueue.New(taskqueue.WithConcurrency(1))
		started := make(chan struct{})
		execCtx1, cancel1 := context.WithCancelCause(context.Background())
		cause1 := errors.New("exec ctx canceled")

		runningTask := taskqueue.Add(q, func(ctx context.Context) (int, error) {
			close(started)
			<-ctx.Done()
			return 0, context.Cause(ctx)
		}, taskqueue.WithTaskContext(execCtx1))
		waitRecv(t, started, 2*time.Second, "running task start")

		var queuedRan atomic.Bool
		execCtx2, cancel2 := context.WithCancelCause(context.Background())
		cause2 := errors.New("queued exec ctx canceled")
		queuedTask := taskqueue.Add(q, func(_ context.Context) (int, error) {
			queuedRan.Store(true)
			return 1, nil
		}, taskqueue.WithTaskContext(execCtx2))

		// Act
		cancel2(cause2)
		_, err2 := queuedTask.Wait(context.Background())
		cancel1(cause1)
		_, err1 := runningTask.Wait(context.Background())

		// Assert
		if !errors.Is(err2, cause2) {
			t.Fatalf("queued ctx err = %v, want %v", err2, cause2)
		}
		if !errors.Is(err1, cause1) {
			t.Fatalf("running ctx err = %v, want %v", err1, cause1)
		}
		if queuedRan.Load() {
			t.Fatalf("queued task canceled by WithTaskContext executed fn")
		}
	})

	t.Run("q.Cancel and q.CancelAll", func(t *testing.T) {
		// Arrange
		q := taskqueue.New(taskqueue.WithAutoStart(false))
		causeA := errors.New("cancel group a")
		causeAll := errors.New("cancel remaining")
		tA := taskqueue.Add(q, func(_ context.Context) (int, error) { return 1, nil }, taskqueue.WithKey("a"))
		tB := taskqueue.Add(q, func(_ context.Context) (int, error) { return 2, nil }, taskqueue.WithKey("b"))

		// Act
		countA := q.Cancel(taskqueue.MatchKey("a"), causeA)
		countRest := q.CancelAll(causeAll)
		_, errA := tA.Wait(context.Background())
		_, errB := tB.Wait(context.Background())

		// Assert
		if countA != 1 || countRest != 1 {
			t.Fatalf("counts = (%d, %d), want (1, 1)", countA, countRest)
		}
		if !errors.Is(errA, causeA) {
			t.Fatalf("errA = %v, want %v", errA, causeA)
		}
		if !errors.Is(errB, causeAll) {
			t.Fatalf("errB = %v, want %v", errB, causeAll)
		}
	})
}

func TestClearQueueCancelsOnlyQueued(t *testing.T) {
	// Arrange
	q := taskqueue.New(taskqueue.WithConcurrency(1))
	started := make(chan struct{})
	release := make(chan struct{})
	var queuedRan atomic.Bool

	running := taskqueue.Add(q, func(_ context.Context) (string, error) {
		close(started)
		<-release
		return "kept-running", nil
	})
	waitRecv(t, started, 2*time.Second, "running task start")

	queued1 := taskqueue.Add(q, func(_ context.Context) (string, error) {
		queuedRan.Store(true)
		return "q1", nil
	})
	queued2 := taskqueue.Add(q, func(_ context.Context) (string, error) {
		queuedRan.Store(true)
		return "q2", nil
	})
	clearCause := errors.New("cleared")

	// Act
	cleared := q.ClearQueue(clearCause)
	_, err1 := queued1.Wait(context.Background())
	_, err2 := queued2.Wait(context.Background())

	// Assert
	if cleared != 2 {
		t.Fatalf("cleared = %d, want 2", cleared)
	}
	if !errors.Is(err1, clearCause) || !errors.Is(err2, clearCause) {
		t.Fatalf("queued errs = (%v, %v), want %v", err1, err2, clearCause)
	}
	if queuedRan.Load() {
		t.Fatalf("cleared queued task executed fn")
	}
	if running.Info().Status != taskqueue.StatusRunning {
		t.Fatalf("running task status = %v, want running", running.Info().Status)
	}

	close(release)
	got, err := running.Wait(context.Background())
	if err != nil || got != "kept-running" {
		t.Fatalf("running result = (%q, %v), want (kept-running, nil)", got, err)
	}
}

func TestRunningCancelRetainsConcurrencySlotUntilExit(t *testing.T) {
	// Arrange
	q := taskqueue.New(taskqueue.WithConcurrency(1))
	firstStarted := make(chan struct{})
	firstExit := make(chan struct{})
	firstDone := make(chan struct{})
	secondStarted := make(chan struct{})

	t1 := taskqueue.Add(q, func(ctx context.Context) (string, error) {
		close(firstStarted)
		<-ctx.Done()
		<-firstExit
		close(firstDone)
		return "", ctx.Err()
	})
	waitRecv(t, firstStarted, 2*time.Second, "t1 start")

	t2 := taskqueue.Add(q, func(_ context.Context) (string, error) {
		close(secondStarted)
		return "t2-ok", nil
	})

	// Act: cancel t1 while its goroutine is still blocked on firstExit
	cause := errors.New("cancel t1")
	if !t1.Cancel(cause) {
		t.Fatalf("expected t1.Cancel to return true")
	}
	_, err1 := t1.Wait(context.Background())

	// Assert: t1 Wait returns immediately, but slot is still held by t1's goroutine
	if !errors.Is(err1, cause) {
		t.Fatalf("t1 err = %v, want %v", err1, cause)
	}
	snap := q.Snapshot()
	if snap.RunningCount != 1 || snap.QueuedCount != 1 {
		t.Fatalf("snapshot while t1 exiting = %+v, want running=1 queued=1", snap)
	}
	select {
	case <-secondStarted:
		t.Fatalf("t2 started before t1 goroutine released slot")
	default:
	}

	// Act: allow t1 goroutine to exit; slot is released and t2 runs
	close(firstExit)
	waitRecv(t, firstDone, 2*time.Second, "t1 goroutine exit")
	waitRecv(t, secondStarted, 2*time.Second, "t2 start after slot release")

	got2, err2 := t2.Wait(context.Background())
	if err2 != nil || got2 != "t2-ok" {
		t.Fatalf("t2 result = (%q, %v), want (t2-ok, nil)", got2, err2)
	}
}

func TestRunningCancelConcurrentReturnNoRace(t *testing.T) {
	// Arrange
	q := taskqueue.New(taskqueue.WithConcurrency(1))
	started := make(chan struct{})
	proceed := make(chan struct{})

	task := taskqueue.Add(q, func(_ context.Context) (string, error) {
		close(started)
		<-proceed
		return "late-result", nil
	})
	waitRecv(t, started, 2*time.Second, "task start")

	// Act: cancel settles done channel while fn returns (value, nil)
	task.Cancel(errors.New("canceled"))
	close(proceed)
	_, err := task.Wait(context.Background())

	// Assert
	if err == nil {
		t.Fatalf("expected cancel error")
	}
	waitForCondition(t, "worker goroutine exits", func() bool {
		return q.Snapshot().Idle
	})
}

package taskqueue_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tai-kun/taskqueue"
)

func TestTimeoutMeasuredFromRunningStartNotQueuedTime(t *testing.T) {
	// Arrange
	const taskTimeout = 60 * time.Millisecond
	q := taskqueue.New(taskqueue.WithConcurrency(1))
	blockerStarted := make(chan struct{})
	releaseBlocker := make(chan struct{})

	blocker := taskqueue.Add(q, func(_ context.Context) (string, error) {
		close(blockerStarted)
		<-releaseBlocker
		return "blocker", nil
	})
	waitRecv(t, blockerStarted, 2*time.Second, "blocker start")

	target := taskqueue.Add(q, func(ctx context.Context) (string, error) {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "finished-in-time", nil
	}, taskqueue.WithTimeout(taskTimeout))

	// Act: keep target queued longer than its execution timeout
	time.Sleep(taskTimeout + 40*time.Millisecond)
	close(releaseBlocker)

	if _, err := blocker.Wait(context.Background()); err != nil {
		t.Fatalf("blocker err = %v", err)
	}
	got, err := target.Wait(context.Background())

	// Assert
	if err != nil {
		t.Fatalf("target err = %v, want nil (timeout must not count queued time)", err)
	}
	if got != "finished-in-time" {
		t.Fatalf("got = %q, want finished-in-time", got)
	}
}

func TestTimeoutErrorsAndDefaultTimeout(t *testing.T) {
	t.Run("WithDefaultTimeout", func(t *testing.T) {
		// Arrange
		const defaultTimeout = 30 * time.Millisecond
		q := taskqueue.New(taskqueue.WithDefaultTimeout(defaultTimeout))

		// Act
		task := taskqueue.Add(q, func(ctx context.Context) (string, error) {
			<-ctx.Done()
			return "", context.Cause(ctx)
		})
		_, err := task.Wait(context.Background())

		// Assert
		if !errors.Is(err, taskqueue.ErrTaskTimeout) {
			t.Fatalf("err = %v, want ErrTaskTimeout", err)
		}
		var te *taskqueue.TaskTimeoutError
		if !errors.As(err, &te) {
			t.Fatalf("err = %T, want *TaskTimeoutError", err)
		}
		if te.Timeout != defaultTimeout {
			t.Fatalf("te.Timeout = %v, want %v", te.Timeout, defaultTimeout)
		}
		if task.Info().Status != taskqueue.StatusCanceled {
			t.Fatalf("status = %v, want canceled", task.Info().Status)
		}
	})

	t.Run("WithTimeout overrides default", func(t *testing.T) {
		// Arrange
		q := taskqueue.New(taskqueue.WithDefaultTimeout(5 * time.Second))
		const perTaskTimeout = 25 * time.Millisecond

		// Act
		task := taskqueue.Add(q, func(ctx context.Context) (string, error) {
			<-ctx.Done()
			return "", context.Cause(ctx)
		}, taskqueue.WithTimeout(perTaskTimeout))
		_, err := task.Wait(context.Background())

		// Assert
		var te *taskqueue.TaskTimeoutError
		if !errors.As(err, &te) || te.Timeout != perTaskTimeout {
			t.Fatalf("err = %v, want *TaskTimeoutError{%v}", err, perTaskTimeout)
		}
	})
}

func TestWithTimeoutZeroDoesNotInvokeFn(t *testing.T) {
	// Arrange
	q := taskqueue.New()
	var ran atomic.Bool

	// Act
	task := taskqueue.Add(q, func(_ context.Context) (string, error) {
		ran.Store(true)
		return "should-not-run", nil
	}, taskqueue.WithTimeout(0))
	_, err := task.Wait(context.Background())

	// Assert
	if ran.Load() {
		t.Fatalf("fn was invoked when WithTimeout(0) was set")
	}
	if !errors.Is(err, taskqueue.ErrTaskTimeout) {
		t.Fatalf("err = %v, want ErrTaskTimeout", err)
	}
	var te *taskqueue.TaskTimeoutError
	if !errors.As(err, &te) || te.Timeout != 0 {
		t.Fatalf("err = %v, want *TaskTimeoutError{0}", err)
	}
	if task.Info().Status != taskqueue.StatusCanceled {
		t.Fatalf("status = %v, want canceled", task.Info().Status)
	}
}

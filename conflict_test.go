package taskqueue_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tai-kun/taskqueue"
)

const (
	resultFirst  = "first"
	resultSecond = "second"
	resultAlive  = "alive"
)

func TestConflictAllowIgnoreReplace(t *testing.T) {
	t.Run("ConflictAllow permits duplicate keys", func(t *testing.T) {
		// Arrange
		q := taskqueue.New(taskqueue.WithAutoStart(false), taskqueue.WithDefaultConflictPolicy(taskqueue.ConflictAllow))

		// Act
		t1 := taskqueue.Add(q, func(_ context.Context) (int, error) { return 1, nil }, taskqueue.WithKey("dup"))
		t2 := taskqueue.Add(q, func(_ context.Context) (int, error) { return 2, nil }, taskqueue.WithKey("dup"))
		q.Resume()
		v1, err1 := t1.Wait(context.Background())
		v2, err2 := t2.Wait(context.Background())

		// Assert
		if err1 != nil || err2 != nil || v1 != 1 || v2 != 2 {
			t.Fatalf("got (%d,%v) and (%d,%v), want (1,nil) and (2,nil)", v1, err1, v2, err2)
		}
	})

	t.Run("ConflictIgnore rejects without mutating snapshot", func(t *testing.T) {
		// Arrange
		q := taskqueue.New(taskqueue.WithAutoStart(false), taskqueue.WithMaxHistory(10))
		t1 := taskqueue.Add(q, func(_ context.Context) (string, error) { return resultFirst, nil }, taskqueue.WithKey("k1"), taskqueue.WithName("n1"))
		before := q.Snapshot()

		// Act
		t2 := taskqueue.Add(q, func(_ context.Context) (string, error) { return resultSecond, nil },
			taskqueue.WithKey("k1"),
			taskqueue.WithName("n1"),
			taskqueue.WithConflictPolicy(taskqueue.ConflictIgnore),
		)
		after := q.Snapshot()
		_, err2 := t2.Wait(context.Background())

		// Assert
		if !errors.Is(err2, taskqueue.ErrTaskIgnored) {
			t.Fatalf("err2 = %v, want ErrTaskIgnored", err2)
		}
		var ie *taskqueue.TaskIgnoredError
		if !errors.As(err2, &ie) || ie.Key != "k1" || ie.Name != "n1" {
			t.Fatalf("ie = %+v, want Key=k1 Name=n1", ie)
		}
		if before.QueuedCount != after.QueuedCount || len(before.Tasks) != len(after.Tasks) {
			t.Fatalf("snapshot changed on ConflictIgnore: before=%+v after=%+v", before, after)
		}

		q.Resume()
		v1, err1 := t1.Wait(context.Background())
		if err1 != nil || v1 != resultFirst {
			t.Fatalf("t1 = (%q, %v), want (first, nil)", v1, err1)
		}
	})

	t.Run("ConflictIgnore falls back to Name when Key is empty", func(t *testing.T) {
		// Arrange
		q := taskqueue.New(taskqueue.WithAutoStart(false))
		taskqueue.Add(q, func(_ context.Context) (int, error) { return 1, nil }, taskqueue.WithName("sync"))

		// Act
		t2 := taskqueue.Add(q, func(_ context.Context) (int, error) { return 2, nil },
			taskqueue.WithName("sync"),
			taskqueue.WithConflictPolicy(taskqueue.ConflictIgnore),
		)
		_, err := t2.Wait(context.Background())

		// Assert
		var ie *taskqueue.TaskIgnoredError
		if !errors.As(err, &ie) || ie.Name != "sync" || ie.Key != "" {
			t.Fatalf("err = %v, want *TaskIgnoredError{Name:sync}", err)
		}
	})

	t.Run("ConflictReplace cancels existing active task", func(t *testing.T) {
		// Arrange
		q := taskqueue.New(taskqueue.WithAutoStart(false))
		var firstRan atomic.Bool
		t1 := taskqueue.Add(q, func(_ context.Context) (string, error) {
			firstRan.Store(true)
			return "old", nil
		}, taskqueue.WithKey("job"))

		// Act
		t2 := taskqueue.Add(q, func(_ context.Context) (string, error) {
			return "new", nil
		}, taskqueue.WithKey("job"), taskqueue.WithConflictPolicy(taskqueue.ConflictReplace))
		q.Resume()
		_, err1 := t1.Wait(context.Background())
		v2, err2 := t2.Wait(context.Background())

		// Assert
		if !errors.Is(err1, taskqueue.ErrTaskCanceled) {
			t.Fatalf("t1 err = %v, want ErrTaskCanceled", err1)
		}
		if firstRan.Load() {
			t.Fatalf("replaced queued task executed fn")
		}
		if err2 != nil || v2 != "new" {
			t.Fatalf("t2 = (%q, %v), want (new, nil)", v2, err2)
		}
	})

	t.Run("completed history does not trigger conflict", func(t *testing.T) {
		// Arrange
		q := taskqueue.New(taskqueue.WithMaxHistory(10), taskqueue.WithDefaultConflictPolicy(taskqueue.ConflictIgnore))
		t1 := taskqueue.Add(q, func(_ context.Context) (string, error) { return resultFirst, nil }, taskqueue.WithKey("once"))
		if _, err := t1.Wait(context.Background()); err != nil {
			t.Fatalf("t1 err = %v", err)
		}

		// Act
		t2 := taskqueue.Add(q, func(_ context.Context) (string, error) { return resultSecond, nil }, taskqueue.WithKey("once"))
		v2, err2 := t2.Wait(context.Background())

		// Assert
		if err2 != nil || v2 != resultSecond {
			t.Fatalf("t2 = (%q, %v), want (second, nil)", v2, err2)
		}
	})

	t.Run("unnamed keyless tasks always allow", func(t *testing.T) {
		// Arrange
		q := taskqueue.New(taskqueue.WithAutoStart(false), taskqueue.WithDefaultConflictPolicy(taskqueue.ConflictIgnore))

		// Act
		t1 := taskqueue.Add(q, func(_ context.Context) (int, error) { return 1, nil })
		t2 := taskqueue.Add(q, func(_ context.Context) (int, error) { return 2, nil })
		q.Resume()
		v1, err1 := t1.Wait(context.Background())
		v2, err2 := t2.Wait(context.Background())

		// Assert
		if err1 != nil || err2 != nil || v1 != 1 || v2 != 2 {
			t.Fatalf("unnamed tasks failed: (%d,%v) (%d,%v)", v1, err1, v2, err2)
		}
	})
}

func TestClosedAndPreCanceledContextPrecedesConflictPolicy(t *testing.T) {
	t.Run("Close precedes ConflictReplace", func(t *testing.T) {
		// Arrange
		q := taskqueue.New(taskqueue.WithConcurrency(1))
		started := make(chan struct{})
		release := make(chan struct{})
		existing := taskqueue.Add(q, func(_ context.Context) (string, error) {
			close(started)
			<-release
			return resultAlive, nil
		}, taskqueue.WithKey("shared"))
		waitRecv(t, started, 2*time.Second, "existing start")

		// Act
		q.Close()
		rejected := taskqueue.Add(q, func(_ context.Context) (string, error) {
			return "never", nil
		}, taskqueue.WithKey("shared"), taskqueue.WithConflictPolicy(taskqueue.ConflictReplace))
		_, rejectedErr := rejected.Wait(context.Background())

		// Assert
		if !errors.Is(rejectedErr, taskqueue.ErrQueueClosed) {
			t.Fatalf("rejected err = %v, want ErrQueueClosed", rejectedErr)
		}
		if existing.Info().Status != taskqueue.StatusRunning {
			t.Fatalf("existing status = %v, want running (must not be replaced)", existing.Info().Status)
		}

		close(release)
		got, err := existing.Wait(context.Background())
		if err != nil || got != resultAlive {
			t.Fatalf("existing = (%q, %v), want (alive, nil)", got, err)
		}
	})

	t.Run("pre-canceled context precedes ConflictReplace", func(t *testing.T) {
		// Arrange
		q := taskqueue.New(taskqueue.WithAutoStart(false))
		existing := taskqueue.Add(q, func(_ context.Context) (string, error) {
			return resultAlive, nil
		}, taskqueue.WithKey("shared"))

		preCtx, cancel := context.WithCancelCause(context.Background())
		preCause := errors.New("already canceled")
		cancel(preCause)

		// Act
		rejected := taskqueue.Add(q, func(_ context.Context) (string, error) {
			return "never", nil
		}, taskqueue.WithKey("shared"), taskqueue.WithTaskContext(preCtx), taskqueue.WithConflictPolicy(taskqueue.ConflictReplace))
		_, rejectedErr := rejected.Wait(context.Background())

		// Assert
		if !errors.Is(rejectedErr, preCause) {
			t.Fatalf("rejected err = %v, want %v", rejectedErr, preCause)
		}
		if existing.Info().Status != taskqueue.StatusQueued {
			t.Fatalf("existing status = %v, want queued (must not be replaced)", existing.Info().Status)
		}

		q.Resume()
		got, err := existing.Wait(context.Background())
		if err != nil || got != resultAlive {
			t.Fatalf("existing = (%q, %v), want (alive, nil)", got, err)
		}
	})
}

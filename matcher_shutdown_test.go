package taskqueue_test

import (
	"context"
	"errors"
	"regexp"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tai-kun/taskqueue"
)

func TestMatchersCancelAndWait(t *testing.T) {
	t.Run("MatchKey MatchName MatchRegexp MatchFunc", func(t *testing.T) {
		// Arrange
		q := taskqueue.New(taskqueue.WithAutoStart(false))
		taskqueue.Add(q, func(_ context.Context) (int, error) { return 1, nil }, taskqueue.WithKey("user:1"), taskqueue.WithName("load"))
		taskqueue.Add(q, func(_ context.Context) (int, error) { return 2, nil }, taskqueue.WithKey("user:2"), taskqueue.WithName("save"))
		taskqueue.Add(q, func(_ context.Context) (int, error) { return 3, nil }, taskqueue.WithKey("order:1"), taskqueue.WithName("export"), taskqueue.WithPriority(9))

		// Act & Assert: MatchKey
		if n := q.Cancel(taskqueue.MatchKey("user:1"), nil); n != 1 {
			t.Fatalf("MatchKey canceled %d, want 1", n)
		}
		// Act & Assert: MatchName
		if n := q.Cancel(taskqueue.MatchName("save"), nil); n != 1 {
			t.Fatalf("MatchName canceled %d, want 1", n)
		}
		// Act & Assert: nil regexp/func/matcher match nothing
		if n := q.Cancel(taskqueue.MatchRegexp(nil), nil); n != 0 {
			t.Fatalf("MatchRegexp(nil) canceled %d, want 0", n)
		}
		if n := q.Cancel(taskqueue.MatchFunc(nil), nil); n != 0 {
			t.Fatalf("MatchFunc(nil) canceled %d, want 0", n)
		}
		if n := q.Cancel(nil, nil); n != 0 {
			t.Fatalf("nil matcher canceled %d, want 0", n)
		}
		// Act & Assert: MatchRegexp
		if n := q.Cancel(taskqueue.MatchRegexp(regexp.MustCompile(`^order:`)), nil); n != 1 {
			t.Fatalf("MatchRegexp canceled %d, want 1", n)
		}

		// Arrange: MatchFunc
		taskqueue.Add(q, func(_ context.Context) (int, error) { return 4, nil }, taskqueue.WithPriority(42))
		// Act & Assert
		if n := q.Cancel(taskqueue.MatchFunc(func(info taskqueue.TaskInfo) bool { return info.Priority == 42 }), nil); n != 1 {
			t.Fatalf("MatchFunc canceled %d, want 1", n)
		}
	})

	t.Run("Wait zero matches returns immediate zero WaitSummary", func(t *testing.T) {
		// Arrange
		q := taskqueue.New(taskqueue.WithAutoStart(false))

		// Act
		summary, err := q.Wait(context.Background(), taskqueue.MatchKey("missing"))

		// Assert
		if err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
		if summary != (taskqueue.WaitSummary{}) {
			t.Fatalf("summary = %+v, want zero WaitSummary", summary)
		}
	})

	t.Run("Wait tracks only tasks active at call time", func(t *testing.T) {
		// Arrange
		q := taskqueue.New(taskqueue.WithConcurrency(2))
		firstStarted := make(chan struct{})
		releaseFirst := make(chan struct{})
		lateStarted := make(chan struct{})
		releaseLate := make(chan struct{})

		taskqueue.Add(q, func(_ context.Context) (string, error) {
			close(firstStarted)
			<-releaseFirst
			return "first", nil
		}, taskqueue.WithKey("grp"))
		waitRecv(t, firstStarted, 2*time.Second, "first start")

		waitDone := make(chan struct {
			summary taskqueue.WaitSummary
			err     error
		}, 1)
		go func() {
			s, err := q.Wait(context.Background(), taskqueue.MatchKey("grp"))
			waitDone <- struct {
				summary taskqueue.WaitSummary
				err     error
			}{summary: s, err: err}
		}()

		// Wait until q.Wait has captured the initial task, then add a second matching task.
		// Using a short yield is unavoidable only because q.Wait does not expose a hook.
		time.Sleep(15 * time.Millisecond)
		late := taskqueue.Add(q, func(_ context.Context) (string, error) {
			close(lateStarted)
			<-releaseLate
			return "late", nil
		}, taskqueue.WithKey("grp"))
		waitRecv(t, lateStarted, 2*time.Second, "late start")

		// Act: finish only the first task while late task is still running
		close(releaseFirst)
		res := waitRecv(t, waitDone, 2*time.Second, "q.Wait return")

		// Assert
		if res.err != nil {
			t.Fatalf("q.Wait err = %v", res.err)
		}
		if res.summary.Total != 1 || res.summary.Fulfilled != 1 {
			t.Fatalf("summary = %+v, want total=1 fulfilled=1 (late task excluded)", res.summary)
		}
		if late.Info().Status != taskqueue.StatusRunning {
			t.Fatalf("late task status = %v, want running", late.Info().Status)
		}

		close(releaseLate)
		if _, err := late.Wait(context.Background()); err != nil {
			t.Fatalf("late err = %v", err)
		}
	})
}

func TestCloseReopenAndDrain(t *testing.T) {
	t.Run("Close rejects new tasks and Reopen accepts again", func(t *testing.T) {
		// Arrange
		q := taskqueue.New(taskqueue.WithConcurrency(1))
		var notifications atomic.Int64
		unsub := q.Subscribe(func(taskqueue.Snapshot) {
			notifications.Add(1)
		})
		defer unsub()

		// Act: idempotent Close
		q.Close()
		q.Close()
		if !q.Snapshot().Closed {
			t.Fatalf("expected Closed=true")
		}
		if notifications.Load() != 1 {
			t.Fatalf("idempotent Close notifications = %d, want 1", notifications.Load())
		}

		rejected := taskqueue.Add(q, func(_ context.Context) (string, error) { return "no", nil })
		_, rejectedErr := rejected.Wait(context.Background())

		// Assert
		if !errors.Is(rejectedErr, taskqueue.ErrQueueClosed) {
			t.Fatalf("rejected err = %v, want ErrQueueClosed", rejectedErr)
		}

		// Act: idempotent Reopen
		q.Reopen()
		q.Reopen()
		if q.Snapshot().Closed {
			t.Fatalf("expected Closed=false after Reopen")
		}
		accepted := taskqueue.Add(q, func(_ context.Context) (string, error) { return "yes", nil })
		got, err := accepted.Wait(context.Background())

		// Assert
		if err != nil || got != "yes" {
			t.Fatalf("accepted = (%q, %v), want (yes, nil)", got, err)
		}
	})

	t.Run("Drain closes queue and waits for existing tasks", func(t *testing.T) {
		// Arrange
		q := taskqueue.New(taskqueue.WithConcurrency(2))
		started := make(chan struct{}, 2)
		release := make(chan struct{})
		taskqueue.Add(q, func(_ context.Context) (string, error) {
			started <- struct{}{}
			<-release
			return "ok", nil
		})
		taskqueue.Add(q, func(_ context.Context) (string, error) {
			started <- struct{}{}
			<-release
			return "", errors.New("boom")
		})
		waitRecv(t, started, 2*time.Second, "first task start")
		waitRecv(t, started, 2*time.Second, "second task start")

		drainDone := make(chan struct {
			summary taskqueue.WaitSummary
			err     error
		}, 1)
		go func() {
			s, err := q.Drain(context.Background())
			drainDone <- struct {
				summary taskqueue.WaitSummary
				err     error
			}{summary: s, err: err}
		}()

		waitForCondition(t, "queue closed by Drain", func() bool {
			return q.Snapshot().Closed
		})

		// Act: new submission after Drain must be rejected
		rejected := taskqueue.Add(q, func(_ context.Context) (string, error) { return "late", nil })
		_, rejectedErr := rejected.Wait(context.Background())
		close(release)
		res := waitRecv(t, drainDone, 2*time.Second, "Drain completion")

		// Assert
		if !errors.Is(rejectedErr, taskqueue.ErrQueueClosed) {
			t.Fatalf("rejected err = %v, want ErrQueueClosed", rejectedErr)
		}
		if res.err != nil {
			t.Fatalf("Drain err = %v", res.err)
		}
		if res.summary.Total != 2 || res.summary.Fulfilled != 1 || res.summary.Rejected != 1 || res.summary.Canceled != 0 {
			t.Fatalf("Drain summary = %+v, want total=2 fulfilled=1 rejected=1", res.summary)
		}
	})
}

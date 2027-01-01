package taskqueue_test

import (
	"context"
	"errors"
	"fmt"

	"github.com/tai-kun/taskqueue"
)

func ExampleQueue_priorityAndConcurrency() {
	q := taskqueue.New(taskqueue.WithConcurrency(1), taskqueue.WithAutoStart(false))

	low := taskqueue.Add(q, func(_ context.Context) (string, error) {
		return "low", nil
	}, taskqueue.WithPriority(1))
	high := taskqueue.Add(q, func(_ context.Context) (string, error) {
		return "high", nil
	}, taskqueue.WithPriority(10))

	q.Resume()
	summary, _ := q.WaitAll(context.Background())

	highVal, _ := high.Wait(context.Background())
	lowVal, _ := low.Wait(context.Background())
	fmt.Println(highVal, lowVal, summary.Fulfilled)
	// Output:
	// high low 2
}

func ExampleQueue_conflictIgnore() {
	q := taskqueue.New(taskqueue.WithAutoStart(false))

	_ = taskqueue.Add(q, func(_ context.Context) (string, error) {
		return "initial", nil
	}, taskqueue.WithKey("sync"))

	dup := taskqueue.Add(q, func(_ context.Context) (string, error) {
		return "duplicate", nil
	}, taskqueue.WithKey("sync"), taskqueue.WithConflictPolicy(taskqueue.ConflictIgnore))

	_, err := dup.Wait(context.Background())
	fmt.Println(errors.Is(err, taskqueue.ErrTaskIgnored))
	// Output:
	// true
}

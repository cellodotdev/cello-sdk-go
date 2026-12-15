package workertest_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cellodotdev/cello-sdk-go/worker"
	"github.com/cellodotdev/cello-sdk-go/worker/workertest"
)

type sumInput struct{ A, B int }

func TestRunReturnsTypedHandlerOutput(t *testing.T) {
	res, err := workertest.Run(t.Context(), func(w *worker.Worker) {
		worker.Register(w, "sum", func(_ context.Context, in sumInput) (int, error) { return in.A + in.B, nil })
	}, workertest.Task{Name: "sum", Input: sumInput{A: 2, B: 40}})
	if err != nil {
		t.Fatal(err)
	}
	var got int
	if err := res.DecodeOutput(&got); err != nil || got != 42 || !res.Succeeded() || res.TaskName != "sum" {
		t.Fatalf("result = %+v (output %d, %v), want succeeded with 42", res, got, err)
	}
}

func TestRunReportsNonRetryableFailure(t *testing.T) {
	res, err := workertest.Run(t.Context(), func(w *worker.Worker) {
		w.Handle("fail", func(context.Context, worker.Task) (any, error) { return nil, worker.NonRetryable(errors.New("final")) })
	}, workertest.Task{Name: "fail", MaxAttempts: 3})
	if err != nil {
		t.Fatal(err)
	}
	if res.Succeeded() || !res.NonRetryable() || res.Error != "final" {
		t.Fatalf("result = %+v, want a non-retryable failure with message final", res)
	}
	if err := res.DecodeOutput(new(int)); err == nil {
		t.Fatal("DecodeOutput of a failed result returned no error")
	}
}

func TestRunShowsAttemptAndDeadlineToTheHandler(t *testing.T) {
	deadline := time.Now().Add(time.Hour).UTC()
	var got atomic.Value
	res, err := workertest.Run(t.Context(), func(w *worker.Worker) {
		w.Handle("probe", func(ctx context.Context, task worker.Task) (any, error) {
			fromCtx, _ := worker.TaskFromContext(ctx)
			got.Store([2]worker.Task{task, fromCtx})
			ctxDeadline, ok := ctx.Deadline()
			if !ok || !ctxDeadline.Equal(deadline) {
				return nil, errors.New("context deadline is not the task deadline")
			}
			return nil, nil
		})
	}, workertest.Task{Name: "probe", Attempt: 3, MaxAttempts: 5, Deadline: deadline})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Succeeded() {
		t.Fatalf("result = %+v, want the handler's own deadline check to pass", res)
	}
	pair, _ := got.Load().([2]worker.Task)
	for i, task := range pair {
		if task.Attempt != 3 || task.MaxAttempts != 5 || !task.Deadline.Equal(deadline) {
			t.Fatalf("task %d = attempt %d of %d, deadline %v, want attempt 3 of 5 with deadline %v", i, task.Attempt, task.MaxAttempts, task.Deadline, deadline)
		}
	}
}

func TestRunErrorsWhenTheTaskEndsWithoutAResult(t *testing.T) {
	_, err := workertest.Run(t.Context(), func(w *worker.Worker) {
		w.Handle("slow", func(ctx context.Context, _ worker.Task) (any, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
	}, workertest.Task{Name: "slow", Deadline: time.Now().Add(100 * time.Millisecond)})
	if err == nil || !strings.Contains(err.Error(), "timeout") {
		t.Fatalf("Run error = %v, want one that names the timeout", err)
	}
}

func TestRunErrorsWhenTheWorkerCannotStart(t *testing.T) {
	_, err := workertest.Run(t.Context(), func(*worker.Worker) {}, workertest.Task{Name: "x"})
	if err == nil || !strings.Contains(err.Error(), "no handlers registered") {
		t.Fatalf("Run error = %v, want the worker's registration error", err)
	}
}

func TestRunStopsWhenTheContextEnds(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	release := make(chan struct{})
	defer close(release)
	_, err := workertest.Run(ctx, func(w *worker.Worker) {
		w.Handle("hang", func(context.Context, worker.Task) (any, error) {
			<-release // ignores cancellation: Run must still return
			return nil, nil
		})
	}, workertest.Task{Name: "hang"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Run error = %v, want context.DeadlineExceeded", err)
	}
}

func TestRunErrorsWhenNoHandlerServesTheTask(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	_, err := workertest.Run(ctx, func(w *worker.Worker) {
		worker.Register(w, "greet", func(context.Context, string) (string, error) { return "", nil })
	}, workertest.Task{Name: "gret"}) // a typo
	if err == nil || !strings.Contains(err.Error(), `no handler is registered for task "gret"`) {
		t.Fatalf("Run error = %v, want one that names the unserved task, not a timeout", err)
	}
}

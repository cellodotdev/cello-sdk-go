package worker_test

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cellodotdev/cello-sdk-go/worker"
	"github.com/cellodotdev/cello-sdk-go/worker/workertest"
)

// causes records how handler contexts ended, by task id.
type causes struct {
	mu sync.Mutex
	m  map[string]error
}

func (c *causes) set(id string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.m == nil {
		c.m = map[string]error{}
	}
	c.m[id] = err
}

func (c *causes) ended(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.m[id]
	return ok
}

func (c *causes) cause(id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.m[id]
}

func TestDeadlineEndsHandlerWithoutReporting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		var seen causes
		stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) {
			w.Handle("block", func(ctx context.Context, task worker.Task) (any, error) {
				<-ctx.Done()
				seen.set(task.ID, context.Cause(ctx))
				return nil, ctx.Err()
			})
			w.Handle("echo", echo)
		})
		first := o.Enqueue(workertest.Task{Name: "block", Deadline: time.Now().Add(5 * time.Second)})
		waitFor(t, "the handler to end", func() bool { return seen.ended(first) })

		// The slot is held until the heartbeat shows the orchestrator stopped the task, so a
		// task queued now runs only after that, on the same capacity of 1.
		second := o.Enqueue(workertest.Task{Name: "echo", Input: "next"})
		res := waitResults(t, o, 1)
		if err := stop(); err != nil {
			t.Fatal(err)
		}

		if cause := seen.cause(first); !errors.Is(cause, context.DeadlineExceeded) {
			t.Fatalf("handler context cause = %v, want context.DeadlineExceeded", cause)
		}
		if len(res) != 1 || res[0].TaskID != second {
			t.Fatalf("results = %+v, want only the second task: a task past its deadline is never reported", res)
		}
		if got := len(requests(o, http.MethodPost, "/tasks/"+first+"/result")); got != 0 {
			t.Fatalf("result requests for the expired task = %d, want 0", got)
		}
	})
}

func TestStopCancelsOnlyTheNamedTask(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		var seen causes
		release := make(chan struct{})
		started := make(chan string, 2)
		stop := startWorker(t, o, worker.Options{Capacity: 2}, func(w *worker.Worker) {
			w.Handle("block", func(ctx context.Context, task worker.Task) (any, error) {
				started <- task.ID
				select {
				case <-ctx.Done():
					seen.set(task.ID, context.Cause(ctx))
					return nil, ctx.Err()
				case <-release:
					return "done", nil
				}
			})
		})
		stopped := o.Enqueue(workertest.Task{Name: "block"})
		kept := o.Enqueue(workertest.Task{Name: "block"})
		<-started
		<-started

		o.Stop(stopped)
		waitFor(t, "the stopped handler to end", func() bool { return seen.ended(stopped) })
		if seen.ended(kept) {
			t.Fatal("the other handler was cancelled too")
		}
		close(release)
		res := waitResults(t, o, 1)
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if cause := seen.cause(stopped); !errors.Is(cause, worker.ErrTaskStopped) {
			t.Fatalf("cause = %v, want ErrTaskStopped", cause)
		}
		if len(res) != 1 || res[0].TaskID != kept {
			t.Fatalf("results = %+v, want only the task that was not stopped", res)
		}
	})
}

func TestTaskMetadata(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		deadline := time.Now().Add(time.Hour).UTC()
		got := make(chan [2]worker.Task, 1)
		stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) {
			w.Handle("score-user", func(ctx context.Context, task worker.Task) (any, error) {
				fromCtx, _ := worker.TaskFromContext(ctx)
				got <- [2]worker.Task{task, fromCtx}
				return nil, nil
			})
		})
		o.Enqueue(workertest.Task{
			ID: "11111111-1111-4111-8111-111111111111", Name: "score-user", Input: []int{1}, Attempt: 2, MaxAttempts: 3,
			Deadline: deadline, RunID: "run-1", Namespace: "cello-dev", Pipeline: "match-scoring",
			StageIndex: 1, BatchIndex: 2, BatchCount: 3,
			Traceparent: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", Tracestate: "k=v",
		})
		pair := <-got
		waitResults(t, o, 1)
		if err := stop(); err != nil {
			t.Fatal(err)
		}

		task := pair[0]
		reg := o.Registrations()[0]
		want := worker.Task{
			ID: "11111111-1111-4111-8111-111111111111", Name: "score-user", Attempt: 2, MaxAttempts: 3, Input: []byte("[1]"),
			Deadline: deadline, RunID: "run-1", Namespace: "cello-dev", Pipeline: "match-scoring", Stage: "score-user",
			StageIndex: 1, BatchIndex: 2, BatchCount: 3,
			Traceparent: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", Tracestate: "k=v",
			WorkerID: reg.WorkerID,
		}
		if !taskEqual(task, want) {
			t.Fatalf("task = %+v\nwant   %+v", task, want)
		}
		if !taskEqual(pair[1], want) {
			t.Fatalf("task from context = %+v, want the task the handler received", pair[1])
		}
	})
}

func taskEqual(a, b worker.Task) bool {
	return a.ID == b.ID && a.Name == b.Name && a.Attempt == b.Attempt && a.MaxAttempts == b.MaxAttempts &&
		string(a.Input) == string(b.Input) && a.Deadline.Equal(b.Deadline) && a.RunID == b.RunID &&
		a.Namespace == b.Namespace && a.Pipeline == b.Pipeline && a.Stage == b.Stage && a.StageIndex == b.StageIndex &&
		a.BatchIndex == b.BatchIndex && a.BatchCount == b.BatchCount && a.Traceparent == b.Traceparent &&
		a.Tracestate == b.Tracestate && a.WorkerID == b.WorkerID && a.Priority == b.Priority
}

func TestResultForStoppedTaskIsSentOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		release := make(chan struct{})
		var started atomic.Bool
		stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) {
			w.Handle("block", func(context.Context, worker.Task) (any, error) {
				started.Store(true)
				<-release
				return "late", nil
			})
		})
		id := o.Enqueue(workertest.Task{Name: "block"})
		waitFor(t, "the handler to start", started.Load)

		// The handler ends before the next heartbeat can tell it the task was stopped.
		o.Stop(id)
		close(release)
		waitFor(t, "the result request", func() bool { return len(requests(o, http.MethodPost, "/result")) > 0 })
		time.Sleep(time.Minute) // a retry would show within the backoff
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if got := len(requests(o, http.MethodPost, "/result")); got != 1 {
			t.Fatalf("result requests = %d, want 1: a 409 is not retried", got)
		}
		if got := len(o.Results()); got != 0 {
			t.Fatalf("recorded results = %d, want 0", got)
		}
	})
}

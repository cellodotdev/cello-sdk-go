package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cellodotdev/cello-sdk-go/worker"
	"github.com/cellodotdev/cello-sdk-go/worker/workertest"
)

// recordingMetrics is a worker.Metrics that keeps every call.
type recordingMetrics struct {
	mu       sync.Mutex
	started  []string
	finished []string // "name:status"
}

func (m *recordingMetrics) TaskStarted(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.started = append(m.started, name)
}

func (m *recordingMetrics) TaskFinished(name, status string, _ time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.finished = append(m.finished, name+":"+status)
}

func (m *recordingMetrics) snapshot() (started, finished []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.started), slices.Clone(m.finished)
}

func TestLogLinesCarryTaskAttributes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		var logs syncBuffer
		stop := startWorker(t, o, worker.Options{Logger: slog.New(slog.NewJSONHandler(&logs, nil))}, func(w *worker.Worker) { w.Handle("score", echo) })
		id := o.Enqueue(workertest.Task{Name: "score", Input: 1, Attempt: 2, MaxAttempts: 3, RunID: "run-7", Namespace: "cello-dev", Pipeline: "scoring"})
		waitResults(t, o, 1)
		if err := stop(); err != nil {
			t.Fatal(err)
		}

		lines := map[string]map[string]any{}
		for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
			var rec map[string]any
			if err := json.Unmarshal([]byte(line), &rec); err != nil {
				t.Fatalf("log line %q is not JSON: %v", line, err)
			}
			lines[rec["msg"].(string)] = rec
		}
		for _, msg := range []string{"task claimed", "task reported"} {
			rec, ok := lines[msg]
			if !ok {
				t.Fatalf("no %q line in\n%s", msg, logs.String())
			}
			want := map[string]any{
				"run_id": "run-7", "task_id": id, "task_name": "score", "attempt": float64(2),
				"namespace": "cello-dev", "pipeline": "scoring", "stage": "score", "worker_id": o.Registrations()[0].WorkerID,
			}
			for k, v := range want {
				if rec[k] != v {
					t.Errorf("%s: %s = %v, want %v", msg, k, rec[k], v)
				}
			}
		}
		if lines["task reported"]["status"] != "succeeded" {
			t.Errorf("task reported status = %v, want succeeded", lines["task reported"]["status"])
		}
		for _, msg := range []string{"registered", "deregistered"} {
			if lines[msg]["worker_id"] == nil {
				t.Errorf("%q line has no worker_id", msg)
			}
		}
	})
}

func TestTaskReleasedLogsReason(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		var logs syncBuffer
		started := make(chan struct{})
		stop := startWorker(t, o, worker.Options{Logger: slog.New(slog.NewTextHandler(&logs, nil))}, func(w *worker.Worker) {
			w.Handle("block", func(ctx context.Context, _ worker.Task) (any, error) {
				close(started)
				<-ctx.Done()
				return nil, ctx.Err()
			})
		})
		id := o.Enqueue(workertest.Task{Name: "block"})
		<-started
		o.Stop(id)
		waitFor(t, "the release line", func() bool { return strings.Contains(logs.String(), "task released") })
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(logs.String(), "reason=stopped") {
			t.Fatalf("log = %s, want task released with reason=stopped", logs.String())
		}
	})
}

func TestMetricsSeeEveryTaskOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		o.FailNext(http.MethodPost, "/result", 1, http.StatusConflict) // the first result is refused
		var m recordingMetrics
		stop := startWorker(t, o, worker.Options{Metrics: &m, Capacity: 4}, func(w *worker.Worker) {
			w.Handle("ok", echo)
			w.Handle("bad", func(context.Context, worker.Task) (any, error) { return nil, errors.New("boom") })
			w.Handle("again", func(context.Context, worker.Task) (any, error) { return nil, worker.Retry(time.Hour) })
		})
		o.Enqueue(workertest.Task{Name: "ok", Input: 1})
		waitFor(t, "the refused result", func() bool { return len(requests(o, http.MethodPost, "/result")) == 1 })
		o.Enqueue(workertest.Task{Name: "bad"})
		o.Enqueue(workertest.Task{Name: "again"})
		waitResults(t, o, 2)
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		started, finished := m.snapshot()
		slices.Sort(started)
		slices.Sort(finished)
		if want := []string{"again", "bad", "ok"}; !slices.Equal(started, want) {
			t.Fatalf("TaskStarted calls = %v, want %v", started, want)
		}
		if want := []string{"again:retry", "bad:failed", "ok:dropped"}; !slices.Equal(finished, want) {
			t.Fatalf("TaskFinished calls = %v, want %v", finished, want)
		}
	})
}

func TestOnFailureRunsOncePerFailedResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator(workertest.WithPayloadLimits(256, 1024))
		var mu sync.Mutex
		var failures []string
		var carried []string
		hook := func(ctx context.Context, task worker.Task, err error) {
			mu.Lock()
			defer mu.Unlock()
			failures = append(failures, task.Name+": "+err.Error())
			if got, ok := worker.TaskFromContext(ctx); ok {
				carried = append(carried, got.ID)
			}
			if ctx.Err() != nil {
				failures = append(failures, "hook context was cancelled")
			}
			if task.Name == "panic-in-hook" {
				panic("hook exploded")
			}
		}
		stop := startWorker(t, o, worker.Options{Capacity: 8, OnFailure: hook}, func(w *worker.Worker) {
			w.Handle("ok", echo)
			w.Handle("again", func(context.Context, worker.Task) (any, error) { return nil, worker.Retry(time.Hour) })
			w.Handle("bad", func(context.Context, worker.Task) (any, error) { return nil, errors.New("boom") })
			w.Handle("fatal", func(context.Context, worker.Task) (any, error) { return nil, worker.NonRetryable(errors.New("never")) })
			w.Handle("explodes", func(context.Context, worker.Task) (any, error) { panic("kaboom") })
			w.Handle("unencodable", func(context.Context, worker.Task) (any, error) { return func() {}, nil })
			w.Handle("panic-in-hook", func(context.Context, worker.Task) (any, error) { return nil, errors.New("hooked") })
		})
		for _, name := range []string{"ok", "again", "bad", "fatal", "explodes", "unencodable", "panic-in-hook"} {
			o.Enqueue(workertest.Task{Name: name})
		}
		waitResults(t, o, 7)
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		slices.Sort(failures)
		want := []string{
			"bad: boom",
			"explodes: panic: value of type string",
			"fatal: never",
			"panic-in-hook: hooked",
			"unencodable: encode output: func() does not encode as JSON",
		}
		if !slices.Equal(failures, want) {
			t.Fatalf("hook calls = %q\nwant       %q", failures, want)
		}
		if len(carried) != len(want) {
			t.Fatalf("the hook context carried the task %d times, want %d", len(carried), len(want))
		}
	})
}

func TestOnFailureSeesRefusedUpload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator(workertest.WithPayloadLimits(256, 1024))
		o.FailNext(http.MethodPut, "/output", 1, http.StatusRequestEntityTooLarge)
		var got worker.Task
		var gotErr error
		var mu sync.Mutex
		stop := startWorker(t, o, worker.Options{OnFailure: func(_ context.Context, task worker.Task, err error) {
			mu.Lock()
			defer mu.Unlock()
			got, gotErr = task, err
		}}, func(w *worker.Worker) {
			w.Handle("big", func(context.Context, worker.Task) (any, error) { return strings.Repeat("x", 400), nil })
		})
		o.Enqueue(workertest.Task{Name: "big"})
		waitResults(t, o, 1)
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		if got.Name != "big" || gotErr == nil || !strings.Contains(gotErr.Error(), "exceeds the orchestrator's payload limit") {
			t.Fatalf("hook got %q and %v, want the refused upload", got.Name, gotErr)
		}
	})
}

func TestInterceptorsWrapHandlersOutermostFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		var mu sync.Mutex
		var trace []string
		note := func(s string) {
			mu.Lock()
			defer mu.Unlock()
			trace = append(trace, s)
		}
		interceptor := func(name string) worker.Interceptor {
			return func(ctx context.Context, task worker.Task, next worker.Handler) (any, error) {
				if _, ok := worker.TaskFromContext(ctx); !ok {
					t.Errorf("%s: context carries no task", name)
				}
				note(name + " before")
				out, err := next(ctx, task)
				note(name + " after")
				return out, err
			}
		}
		stop := startWorker(t, o, worker.Options{Interceptors: []worker.Interceptor{interceptor("outer"), interceptor("inner")}},
			func(w *worker.Worker) {
				w.Handle("echo", func(_ context.Context, task worker.Task) (any, error) {
					note("handler")
					return task.Input, nil
				})
			})
		o.Enqueue(workertest.Task{Name: "echo", Input: "x"})
		waitResults(t, o, 1)
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		want := []string{"outer before", "inner before", "handler", "inner after", "outer after"}
		if !slices.Equal(trace, want) {
			t.Fatalf("call order = %v, want %v", trace, want)
		}
	})
}

func TestPanicInInterceptorFailsTheTask(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		stop := startWorker(t, o, worker.Options{Interceptors: []worker.Interceptor{
			func(context.Context, worker.Task, worker.Handler) (any, error) { panic("interceptor bug") },
		}}, func(w *worker.Worker) { w.Handle("echo", echo) })
		o.Enqueue(workertest.Task{Name: "echo"})
		res := waitResults(t, o, 1)[0]
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if res.Status != "failed" || res.Error != "panic: value of type string" {
			t.Fatalf("result = %+v, want a failure that names the panic", res)
		}
	})
}

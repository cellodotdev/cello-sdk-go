package worker_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cellodotdev/cello-sdk-go/worker"
	"github.com/cellodotdev/cello-sdk-go/worker/workertest"
)

func TestSingleTaskExitCodes(t *testing.T) {
	tests := []struct {
		name     string
		handler  worker.Handler
		before   func(o *workertest.Orchestrator)
		wantCode int
		wantErr  string
		wantIs   error
		features []string // not nil: the features the fake advertises
		notFinal bool     // the error must not satisfy ErrTaskFailedFinal
	}{
		{name: "succeeded", handler: echo, wantCode: 0},
		{
			name:     "failed",
			handler:  func(context.Context, worker.Task) (any, error) { return nil, errors.New("boom") },
			wantCode: 1, wantErr: "worker: task failed: boom", wantIs: worker.ErrTaskFailed,
		},
		{
			name: "failed without retry",
			handler: func(context.Context, worker.Task) (any, error) {
				return nil, worker.NonRetryable(errors.New("bad input"))
			},
			wantCode: 3, wantErr: "worker: task failed without retry: bad input", wantIs: worker.ErrTaskFailedFinal,
		},
		{
			name:     "failed without retry on an orchestrator without result-retry",
			features: []string{},
			handler: func(context.Context, worker.Task) (any, error) {
				return nil, worker.NonRetryable(errors.New("bad input"))
			},
			wantCode: 1, wantErr: "worker: task failed: bad input", wantIs: worker.ErrTaskFailed, notFinal: true,
		},
		{
			name:     "asked for a retry",
			handler:  func(context.Context, worker.Task) (any, error) { return nil, worker.Retry(0) },
			wantCode: 1, wantErr: "retry requested", wantIs: worker.ErrTaskFailed,
		},
		{
			name: "session lost before the task", handler: echo, before: func(o *workertest.Orchestrator) { o.ForgetWorkers() },
			wantCode: 2, wantIs: worker.ErrSessionLost,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var opts []workertest.Option
				if tt.features != nil {
					opts = append(opts, workertest.WithFeatures(tt.features...))
				}
				o := workertest.NewOrchestrator(opts...)
				h := startHandle(t, o, worker.Options{Lifecycle: worker.SingleTask}, func(w *worker.Worker) { w.Handle("work", tt.handler) })
				if tt.before != nil {
					waitFor(t, "registration", func() bool { return len(o.Registrations()) == 1 })
					tt.before(o)
				} else {
					o.Enqueue(workertest.Task{Name: "work", Input: 1})
				}
				err := h.Wait() // Run ends by itself: no cancellation
				if got := worker.ExitCode(err); got != tt.wantCode {
					t.Fatalf("exit code = %d (Run error %v), want %d", got, err, tt.wantCode)
				}
				if tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)) {
					t.Fatalf("Run error = %v, want it to contain %q", err, tt.wantErr)
				}
				if tt.wantIs != nil && !errors.Is(err, tt.wantIs) {
					t.Fatalf("Run error = %v, want errors.Is %v", err, tt.wantIs)
				}
				if tt.notFinal && errors.Is(err, worker.ErrTaskFailedFinal) {
					t.Fatalf("Run error = %v, want it not to satisfy ErrTaskFailedFinal", err)
				}
				if tt.wantCode == 3 && !errors.Is(err, worker.ErrTaskFailed) {
					t.Fatalf("Run error = %v, want it to satisfy ErrTaskFailed as well", err)
				}
				if order(o, http.MethodDelete, "/v1/workers/") >= 0 && tt.name != "session lost before the task" {
					t.Fatal("single-task worker called DELETE: the orchestrator removes it with its first result")
				}
				if reg := o.Registrations()[0]; reg.Lifecycle != "single-task" || reg.Capacity != 1 {
					t.Fatalf("registration = %+v, want single-task with capacity 1", reg)
				}
			})
		})
	}
}

func TestSingleTaskKeepsPollingAfterDroppedResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		o.FailNext(http.MethodPost, "/result", 1, http.StatusConflict)
		var runs atomic.Int32
		h := startHandle(t, o, worker.Options{Lifecycle: worker.SingleTask}, func(w *worker.Worker) {
			w.Handle("work", func(context.Context, worker.Task) (any, error) { runs.Add(1); return "ok", nil })
		})
		o.Enqueue(workertest.Task{Name: "work"})
		// The 409 left the task assigned in the fake until its lost-delivery rule releases it.
		if err := h.Wait(); err != nil {
			t.Fatal(err)
		}
		if runs.Load() != 2 || len(o.Results()) != 1 {
			t.Fatalf("handler ran %d times with %d recorded results, want the task delivered again after the dropped result", runs.Load(), len(o.Results()))
		}
	})
}

func TestSingleTaskShutDownBeforeItsTaskIsNotSuccess(t *testing.T) {
	tests := []struct{ name string }{
		{name: "handler still running"},
		{name: "idle"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				o := workertest.NewOrchestrator()
				var started atomic.Bool
				h := startHandle(t, o, worker.Options{Lifecycle: worker.SingleTask, DrainTimeout: time.Second}, func(w *worker.Worker) {
					w.Handle("block", func(ctx context.Context, _ worker.Task) (any, error) {
						started.Store(true)
						<-ctx.Done()
						return nil, ctx.Err()
					})
				})
				waitFor(t, "registration", func() bool { return len(o.Registrations()) == 1 })
				if tt.name == "handler still running" {
					o.Enqueue(workertest.Task{Name: "block"})
					waitFor(t, "the handler to start", started.Load)
				}
				err := h.Stop()
				if !errors.Is(err, worker.ErrShutdown) || worker.ExitCode(err) != worker.ExitError {
					t.Fatalf("Run error = %v (exit %d), want ErrShutdown and exit 2: a Job must not count the unfinished task as done", err, worker.ExitCode(err))
				}
				if order(o, http.MethodDelete, o.Registrations()[0].WorkerID) < 0 {
					t.Fatal("worker did not deregister, so its task stays assigned")
				}
			})
		})
	}
}

func TestSingleTaskRequiresCapacityOne(t *testing.T) {
	_, err := worker.New(worker.Options{BaseURL: "http://orchestrator.test", Lifecycle: worker.SingleTask, Capacity: 2})
	if err == nil || !strings.Contains(err.Error(), "single-task lifecycle requires capacity 1") {
		t.Fatalf("New error = %v, want the capacity rule", err)
	}
	t.Setenv("CELLO_WORKER_CAPACITY", "3")
	if _, err = worker.New(worker.Options{BaseURL: "http://orchestrator.test", Lifecycle: worker.SingleTask}); err == nil {
		t.Fatal("New accepted a single-task worker whose environment capacity is 3")
	}
}

func TestSingleTaskRejectsLimit(t *testing.T) {
	o := workertest.NewOrchestrator()
	w, err := worker.New(worker.Options{BaseURL: o.URL(), HTTPClient: o.Client(), Lifecycle: worker.SingleTask})
	if err != nil {
		t.Fatal(err)
	}
	w.Handle("work", echo, worker.Limit(1))
	if err := w.Run(t.Context()); err == nil || !strings.Contains(err.Error(), "single-task") {
		t.Fatalf("Run error = %v, want a registration error naming the single-task lifecycle", err)
	}
}

func TestExitCode(t *testing.T) {
	tests := []struct {
		err  error
		want int
	}{
		{nil, worker.ExitOK},
		{worker.ErrTaskFailed, worker.ExitTaskFailed},
		{worker.ErrTaskFailedFinal, worker.ExitTaskFailedFinal},
		{fmt.Errorf("%w: boom", worker.ErrTaskFailedFinal), worker.ExitTaskFailedFinal},
		{fmt.Errorf("%w: boom", worker.ErrTaskFailed), worker.ExitTaskFailed},
		{worker.ErrSessionLost, worker.ExitError},
		{errors.New("worker: register: 400"), worker.ExitError},
	}
	for _, tt := range tests {
		if got := worker.ExitCode(tt.err); got != tt.want {
			t.Errorf("ExitCode(%v) = %d, want %d", tt.err, got, tt.want)
		}
	}
}

// Main installs a signal handler, so these tests run in real time, outside a synctest bubble.
func TestMainExitStatus(t *testing.T) {
	t.Run("single task succeeds", func(t *testing.T) {
		o := workertest.NewOrchestrator()
		o.Enqueue(workertest.Task{Name: "work", Input: 1})
		code := worker.Main(worker.Options{BaseURL: o.URL(), HTTPClient: o.Client(), Lifecycle: worker.SingleTask, Logger: slog.New(slog.DiscardHandler)},
			func(w *worker.Worker) { w.Handle("work", echo) })
		if code != worker.ExitOK || len(o.Results()) != 1 {
			t.Fatalf("Main = %d with %d results, want 0 and 1", code, len(o.Results()))
		}
	})
	t.Run("task failure is logged and exits 1", func(t *testing.T) {
		o := workertest.NewOrchestrator()
		o.Enqueue(workertest.Task{Name: "work"})
		var logs bytes.Buffer
		code := worker.Main(worker.Options{BaseURL: o.URL(), HTTPClient: o.Client(), Lifecycle: worker.SingleTask, Logger: slog.New(slog.NewTextHandler(&logs, nil))},
			func(w *worker.Worker) {
				w.Handle("work", func(context.Context, worker.Task) (any, error) { return nil, errors.New("boom") })
			})
		if code != worker.ExitTaskFailed || !strings.Contains(logs.String(), "worker stopped") || !strings.Contains(logs.String(), "boom") {
			t.Fatalf("Main = %d, log = %s, want 1 and an error line naming the failure", code, logs.String())
		}
	})
	t.Run("invalid options exit 2", func(t *testing.T) {
		t.Setenv("CELLO_ORCHESTRATOR_URL", "")
		if code := worker.Main(worker.Options{}, func(*worker.Worker) {}); code != worker.ExitError {
			t.Fatalf("Main = %d, want 2", code)
		}
	})
}

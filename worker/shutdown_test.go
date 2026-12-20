package worker_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cellodotdev/cello-sdk-go/worker"
	"github.com/cellodotdev/cello-sdk-go/worker/workertest"
)

// blockUntil returns a handler that runs until release closes, ignoring its context, and records
// that it started.
func blockUntil(release <-chan struct{}, started *atomic.Bool) worker.Handler {
	return func(context.Context, worker.Task) (any, error) {
		started.Store(true)
		<-release
		return "done", nil
	}
}

func TestShutdownOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		release := make(chan struct{})
		var started atomic.Bool
		// Capacity 2 keeps a poll in flight while the one handler runs.
		h := startHandle(t, o, worker.Options{Capacity: 2}, func(w *worker.Worker) { w.Handle("block", blockUntil(release, &started)) })
		o.Enqueue(workertest.Task{Name: "block"})
		waitFor(t, "the handler to start", started.Load)

		h.cancel()
		waitFor(t, "the drain request", func() bool { return order(o, http.MethodPost, "/drain") >= 0 })
		polls := len(requests(o, http.MethodPost, "/poll"))
		time.Sleep(5 * time.Second) // within the drain timeout: the handler is still running
		if got := len(requests(o, http.MethodPost, "/poll")); got != polls {
			t.Fatalf("poll requests grew from %d to %d during the drain", polls, got)
		}
		if order(o, http.MethodDelete, "/v1/workers/"+o.Registrations()[0].WorkerID) >= 0 {
			t.Fatal("worker deregistered before its handler finished")
		}
		close(release)
		if err := h.Wait(); err != nil {
			t.Fatal(err)
		}

		drain, result, deregister := order(o, http.MethodPost, "/drain"), order(o, http.MethodPost, "/result"), order(o, http.MethodDelete, o.Registrations()[0].WorkerID)
		if drain <= 0 || drain >= result || result >= deregister {
			t.Fatalf("request order: drain at %d, result at %d, deregister at %d, want drain < result < deregister", drain, result, deregister)
		}
		for i, r := range o.Requests() {
			if i > drain && strings.HasSuffix(r.Path, "/poll") {
				t.Fatalf("poll request at %d after the drain request at %d", i, drain)
			}
		}
		if got := o.Results(); len(got) != 1 || !got[0].Succeeded() {
			t.Fatalf("results = %+v, want the handler's result reported during the drain", got)
		}
	})
}

func TestHeartbeatsContinueDuringDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		release := make(chan struct{})
		var started atomic.Bool
		h := startHandle(t, o, worker.Options{}, func(w *worker.Worker) { w.Handle("block", blockUntil(release, &started)) })
		id := o.Enqueue(workertest.Task{Name: "block"})
		waitFor(t, "the handler to start", started.Load)
		h.cancel()
		waitFor(t, "the drain request", func() bool { return order(o, http.MethodPost, "/drain") >= 0 })
		before := len(requests(o, http.MethodPost, "/heartbeat"))
		time.Sleep(5 * time.Second)
		after := requests(o, http.MethodPost, "/heartbeat")
		close(release)
		if err := h.Wait(); err != nil {
			t.Fatal(err)
		}
		if len(after)-before < 3 || !bytes.Contains(after[len(after)-1].Body, []byte(id)) {
			t.Fatalf("heartbeats during the drain: %d new, last body %s, want several that still list the task", len(after)-before, after[len(after)-1].Body)
		}
	})
}

func TestHandlerOutlivingDrainTimeoutIsCancelled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		var seen causes
		var started atomic.Bool
		h := startHandle(t, o, worker.Options{DrainTimeout: 3 * time.Second}, func(w *worker.Worker) {
			w.Handle("block", func(ctx context.Context, task worker.Task) (any, error) {
				started.Store(true)
				<-ctx.Done()
				seen.set(task.ID, context.Cause(ctx))
				return nil, ctx.Err()
			})
		})
		id := o.Enqueue(workertest.Task{Name: "block"})
		waitFor(t, "the handler to start", started.Load)
		cancelled := time.Now()
		h.cancel()
		if err := h.Wait(); err != nil {
			t.Fatal(err)
		}
		if elapsed := time.Since(cancelled); elapsed < 3*time.Second || elapsed > 4*time.Second {
			t.Fatalf("Run returned after %v, want about the 3s drain timeout", elapsed)
		}
		if cause := seen.cause(id); !errors.Is(cause, worker.ErrShutdown) {
			t.Fatalf("handler context cause = %v, want ErrShutdown", cause)
		}
		if order(o, http.MethodDelete, o.Registrations()[0].WorkerID) < 0 {
			t.Fatal("worker did not deregister after cancelling the handler")
		}
		if got := o.Results(); len(got) != 0 {
			t.Fatalf("results = %+v, want none for a cancelled handler", got)
		}
	})
}

func TestDefaultDrainTimeoutIsTwentySeconds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		var started atomic.Bool
		h := startHandle(t, o, worker.Options{}, func(w *worker.Worker) {
			w.Handle("block", func(ctx context.Context, _ worker.Task) (any, error) {
				started.Store(true)
				<-ctx.Done()
				return nil, ctx.Err()
			})
		})
		o.Enqueue(workertest.Task{Name: "block"})
		waitFor(t, "the handler to start", started.Load)
		cancelled := time.Now()
		h.cancel()
		if err := h.Wait(); err != nil {
			t.Fatal(err)
		}
		if elapsed := time.Since(cancelled); elapsed < 20*time.Second || elapsed > 22*time.Second {
			t.Fatalf("Run returned after %v, want about 20s", elapsed)
		}
	})
}

func TestHandlerIgnoringCancellationDoesNotBlockDeregistration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		var logs syncBuffer
		release := make(chan struct{})
		var started atomic.Bool
		h := startHandle(t, o, worker.Options{DrainTimeout: time.Second, Logger: slog.New(slog.NewTextHandler(&logs, nil))},
			func(w *worker.Worker) { w.Handle("block", blockUntil(release, &started)) })
		o.Enqueue(workertest.Task{Name: "block"})
		waitFor(t, "the handler to start", started.Load)
		cancelled := time.Now()
		h.cancel()
		err := h.Wait()
		elapsed := time.Since(cancelled)
		close(release)  // let the abandoned handler end before the test does
		synctest.Wait() // it logs while it ends; read the log only after that
		if err != nil {
			t.Fatal(err)
		}
		if elapsed < 3*time.Second || elapsed > 4*time.Second {
			t.Fatalf("Run returned after %v, want 1s drain timeout plus 2s grace", elapsed)
		}
		if order(o, http.MethodDelete, o.Registrations()[0].WorkerID) < 0 {
			t.Fatal("worker did not deregister")
		}
		if !strings.Contains(logs.String(), "handlers still running after cancellation") {
			t.Fatalf("log = %s\nwant a warning about the handler that ignored its context", logs.String())
		}
	})
}

func TestNegativeDrainTimeoutWaitsWithoutLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		var started atomic.Bool
		var cause atomic.Value
		h := startHandle(t, o, worker.Options{DrainTimeout: -1}, func(w *worker.Worker) {
			w.Handle("slow", func(ctx context.Context, _ worker.Task) (any, error) {
				started.Store(true)
				time.Sleep(10 * time.Minute)
				cause.Store(context.Cause(ctx) == nil)
				return "done", nil
			})
		})
		o.Enqueue(workertest.Task{Name: "slow"})
		waitFor(t, "the handler to start", started.Load)
		h.cancel()
		if err := h.Wait(); err != nil {
			t.Fatal(err)
		}
		if cause.Load() != true || len(o.Results()) != 1 {
			t.Fatalf("handler context alive at the end = %v, results = %d, want the slow handler to finish and report", cause.Load(), len(o.Results()))
		}
	})
}

func TestNoDrainRequestWithoutTheFeature(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator(workertest.WithFeatures("stop-list"))
		h := startHandle(t, o, worker.Options{}, func(w *worker.Worker) { w.Handle("echo", echo) })
		o.Enqueue(workertest.Task{Name: "echo", Input: 1})
		waitResults(t, o, 1)
		if err := h.Stop(); err != nil {
			t.Fatal(err)
		}
		if order(o, http.MethodPost, "/drain") >= 0 {
			t.Fatal("worker sent a drain request to an orchestrator that did not advertise the feature")
		}
		if order(o, http.MethodDelete, o.Registrations()[0].WorkerID) < 0 {
			t.Fatal("worker did not deregister")
		}
	})
}

func TestShutdownHooksRunInOrderAfterDeregistration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		var logs syncBuffer
		var calls []string
		var deregistered []bool
		var cancelled []bool
		h := startHandle(t, o, worker.Options{Logger: slog.New(slog.NewJSONHandler(&logs, nil))}, func(w *worker.Worker) {
			w.Handle("echo", echo)
			hook := func(name string, fn func() error) {
				w.OnShutdown(func(ctx context.Context) error {
					calls = append(calls, name)
					deregistered = append(deregistered, len(requests(o, http.MethodDelete, "")) == 1)
					cancelled = append(cancelled, ctx.Err() != nil)
					return fn()
				})
			}
			hook("first", func() error { return nil })
			hook("fails", func() error { return errors.New("cleanup broke") })
			hook("panics", func() error { panic("cleanup exploded") })
			hook("last", func() error { return nil })
		})
		waitFor(t, "registration", func() bool { return len(o.Registrations()) == 1 })
		if err := h.Stop(); err != nil {
			t.Fatal(err)
		}
		if want := []string{"first", "fails", "panics", "last"}; !slices.Equal(calls, want) {
			t.Fatalf("hooks ran %v, want %v", calls, want)
		}
		for i := range calls {
			if !deregistered[i] || cancelled[i] {
				t.Fatalf("hook %s: after DELETE %t, context cancelled %t; want true, false", calls[i], deregistered[i], cancelled[i])
			}
		}
		for _, want := range []string{"shutdown hook failed", "cleanup broke", "shutdown hook panicked", "cleanup exploded"} {
			if !strings.Contains(logs.String(), want) {
				t.Fatalf("log lacks %q:\n%s", want, logs.String())
			}
		}
	})
}

func TestShutdownHooksRunWhenRegistrationIsRejected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		o.FailNext(http.MethodPost, "/v1/workers", 1, http.StatusBadRequest)
		var ran atomic.Int32
		h := startHandle(t, o, worker.Options{}, func(w *worker.Worker) {
			w.Handle("echo", echo)
			w.OnShutdown(func(context.Context) error { ran.Add(1); return nil })
		})
		if err := h.Wait(); err == nil {
			t.Fatal("Run returned nil, want the rejected registration")
		}
		if ran.Load() != 1 {
			t.Fatalf("hook ran %d times, want once", ran.Load())
		}
	})
}

func TestOnShutdownProblems(t *testing.T) {
	var logs syncBuffer
	w, err := worker.New(worker.Options{BaseURL: "http://orchestrator.test", Logger: slog.New(slog.NewJSONHandler(&logs, nil))})
	if err != nil {
		t.Fatal(err)
	}
	w.Handle("echo", echo)
	w.OnShutdown(nil)
	if err := w.Run(t.Context()); err == nil || !strings.Contains(err.Error(), "OnShutdown: cleanup is nil") {
		t.Fatalf("Run error = %v, want the nil cleanup reported", err)
	}
}

func TestOnShutdownAfterRunIsIgnored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		var logs syncBuffer
		var late atomic.Bool
		var w *worker.Worker
		h := startHandle(t, o, worker.Options{Logger: slog.New(slog.NewJSONHandler(&logs, nil))}, func(ww *worker.Worker) {
			w = ww
			w.Handle("echo", echo)
		})
		waitFor(t, "registration", func() bool { return len(o.Registrations()) == 1 })
		w.OnShutdown(func(context.Context) error { late.Store(true); return nil })
		if err := h.Stop(); err != nil {
			t.Fatal(err)
		}
		if late.Load() || !strings.Contains(logs.String(), "shutdown hook registered after Run; ignored") {
			t.Fatalf("late hook ran %t, log:\n%s", late.Load(), logs.String())
		}
	})
}

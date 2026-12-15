package worker_test

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cellodotdev/cello-sdk-go/worker"
	"github.com/cellodotdev/cello-sdk-go/worker/workertest"
)

// A task that timed out comes back to the same registration while its first delivery is still
// held for the stop list. The new delivery replaces the old one, which must release its slot.
func TestRedeliveryToTheSameWorkerDoesNotLeakASlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		var slowCalls, running atomic.Int32
		release := make(chan struct{})
		h := startHandle(t, o, worker.Options{Capacity: 2}, func(w *worker.Worker) {
			w.Handle("slow", func(ctx context.Context, _ worker.Task) (any, error) {
				if slowCalls.Add(1) == 1 {
					<-ctx.Done() // the first delivery runs past its deadline
					return nil, ctx.Err()
				}
				return "done", nil
			})
			w.Handle("block", func(context.Context, worker.Task) (any, error) {
				running.Add(1)
				<-release
				return nil, nil
			})
		})
		o.Enqueue(workertest.Task{Name: "slow", MaxAttempts: 2, Deadline: time.Now().Add(5 * time.Second)})
		if res := waitResults(t, o, 1); !res[0].Succeeded() || slowCalls.Load() != 2 {
			t.Fatalf("results = %+v after %d deliveries, want the second delivery to succeed", res, slowCalls.Load())
		}
		time.Sleep(3 * time.Second) // the replaced delivery has had its chance to leak

		// Both slots must be usable: two tasks run at once.
		o.Enqueue(workertest.Task{Name: "block"})
		o.Enqueue(workertest.Task{Name: "block"})
		waitFor(t, "two concurrent handlers", func() bool { return running.Load() == 2 })
		close(release)
		waitResults(t, o, 3)

		cancelled := time.Now()
		h.cancel()
		if err := h.Wait(); err != nil {
			t.Fatal(err)
		}
		if elapsed := time.Since(cancelled); elapsed > 5*time.Second {
			t.Fatalf("shutdown took %v, want it to finish at once: a leaked delivery would hold the drain for the whole drain timeout", elapsed)
		}
	})
}

func TestHeartbeatNotFoundRegistersAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		var cause atomic.Value
		started := make(chan struct{})
		stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) {
			w.Handle("block", func(ctx context.Context, _ worker.Task) (any, error) {
				close(started)
				<-ctx.Done()
				cause.Store(context.Cause(ctx))
				return nil, ctx.Err()
			})
			w.Handle("echo", echo)
		})
		o.Enqueue(workertest.Task{Name: "block"})
		<-started
		// Only the heartbeat learns the session is gone: the fake still knows the worker for its poll.
		o.FailNext(http.MethodPost, "/heartbeat", 1, http.StatusNotFound)
		waitFor(t, "a second registration", func() bool { return len(o.Registrations()) == 2 })
		o.Enqueue(workertest.Task{Name: "echo", Input: 1})
		res := waitResults(t, o, 1)
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if c, _ := cause.Load().(error); !errors.Is(c, worker.ErrSessionLost) {
			t.Fatalf("handler context cause = %v, want ErrSessionLost", c)
		}
		if regs := o.Registrations(); res[0].WorkerID != regs[1].WorkerID {
			t.Fatalf("result came from worker %s, want the new registration %s", res[0].WorkerID, regs[1].WorkerID)
		}
	})
}

func TestResultMessages(t *testing.T) {
	t.Run("an error without a message still carries one", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			o := workertest.NewOrchestrator()
			stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) {
				w.Handle("empty", func(context.Context, worker.Task) (any, error) { return nil, errors.New("") })
			})
			o.Enqueue(workertest.Task{Name: "empty"})
			res := waitResults(t, o, 1)[0]
			if err := stop(); err != nil {
				t.Fatal(err)
			}
			// The orchestrator answers 400 to a failed result without a message; the fake does too.
			if res.Status != "failed" || !strings.Contains(res.Error, "without a message") {
				t.Fatalf("result = %+v, want a failed result with a stand-in message", res)
			}
		})
	})
	t.Run("a huge message is shortened to fit the body cap", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			o := workertest.NewOrchestrator(workertest.WithPayloadLimits(512, 4096))
			huge := strings.Repeat("é", 600) + `"quoted"`
			stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) {
				w.Handle("huge", func(context.Context, worker.Task) (any, error) { return nil, errors.New(huge) })
			})
			o.Enqueue(workertest.Task{Name: "huge"})
			res := waitResults(t, o, 1)[0]
			if err := stop(); err != nil {
				t.Fatal(err)
			}
			if res.Status != "failed" || res.Error == "" || !strings.HasPrefix(huge, res.Error) || len(res.Error) >= len(huge) {
				t.Fatalf("result error has %d bytes, want a non-empty prefix of the %d-byte message", len(res.Error), len(huge))
			}
		})
	})
}

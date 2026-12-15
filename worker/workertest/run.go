package workertest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/cellodotdev/cello-sdk-go/worker"
)

// Run runs one task through a real worker against a fresh Orchestrator: it builds the worker, lets
// register bind the handlers, queues t, waits until the orchestrator accepted a result for it,
// shuts the worker down and returns the result. The worker path is exercised: registration,
// polling, the result body and the drain. The orchestrator has no payload storage; use
// NewOrchestrator with WithPayloadLimits to test payloads by reference.
//
// The result of a handler that fails is a Result with status "failed" (see Result.NonRetryable),
// not an error. Run returns an error when no result can arrive: the context ended, the worker
// stopped (for example because a registration was invalid), or the task ended without a result
// because it timed out or was stopped; the message names the reason.
func Run(ctx context.Context, register func(w *worker.Worker), t Task) (Result, error) {
	o := NewOrchestrator()
	w, err := worker.New(worker.Options{
		BaseURL:      o.URL(),
		HTTPClient:   o.Client(),
		Logger:       slog.New(slog.DiscardHandler),
		DrainTimeout: time.Second, // a handler that ignores its context must not hold the test for 20 s
	})
	if err != nil {
		return Result{}, fmt.Errorf("workertest: build worker: %w", err)
	}
	register(w)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var runErr error
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		runErr = w.Run(runCtx)
	}()

	id := o.Enqueue(t)
	res, waitErr := o.waitForResult(ctx, id, stopped, &runErr)

	cancel()
	<-stopped
	switch {
	case waitErr != nil:
		return Result{}, waitErr
	case runErr != nil && !errors.Is(runErr, context.Canceled):
		return Result{}, fmt.Errorf("workertest: worker stopped: %w", runErr)
	}
	return res, nil
}

// waitForResult blocks until the orchestrator holds a result for the task, the task left the
// assigned state without one, the worker stopped or ctx ended.
func (o *Orchestrator) waitForResult(ctx context.Context, id string, workerDone <-chan struct{}, workerErr *error) (Result, error) {
	for {
		o.mu.Lock()
		i := slices.IndexFunc(o.results, func(r Result) bool { return r.TaskID == id })
		if i >= 0 {
			res := o.results[i]
			o.mu.Unlock()
			return res, nil
		}
		t := o.tasks[id]
		var unserved string
		if len(o.regs) > 0 && !slices.ContainsFunc(o.regs, func(r Registration) bool { return slices.Contains(r.Tasks, t.Name) }) {
			unserved = fmt.Sprintf("no handler is registered for task %q", t.Name)
		}
		var ended string
		if t.assignments > 0 && t.state != stateAssigned {
			ended = t.endReason()
		}
		wake := o.wake
		o.mu.Unlock()
		if unserved != "" {
			return Result{}, fmt.Errorf("workertest: %s", unserved)
		}
		if ended != "" {
			return Result{}, fmt.Errorf("workertest: task %q ended without a result: %s", t.Name, ended)
		}

		select {
		case <-wake:
		case <-ctx.Done():
			return Result{}, fmt.Errorf("workertest: waiting for the result of task %q: %w", t.Name, ctx.Err())
		case <-workerDone:
			err := *workerErr // written before workerDone closed
			if err == nil {
				err = errors.New("worker returned")
			}
			return Result{}, fmt.Errorf("workertest: worker stopped before task %q had a result: %w", t.Name, err)
		}
	}
}

// endReason says why a task that was assigned is no longer, without a result. Callers hold o.mu.
func (t *taskState) endReason() string {
	switch {
	case t.errMessage != "":
		return t.errMessage // "timeout", or "worker lost"
	case t.state == stateCancelled:
		return "stopped by the orchestrator"
	default:
		return "released back to the queue"
	}
}

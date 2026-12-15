// Command worker is the Go conformance worker: the worker-under-test contract of
// docs/protocol/worker-v1.md ("Conformance suite") on this SDK. cello's conformance runner
// starts it in an image and drives the scenarios through the orchestrator API. With
// CONFORMANCE_FAULT set it breaks one rule of the protocol on purpose; the negative run expects
// the runner to notice.
package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"time"

	"github.com/cellodotdev/cello-sdk-go/worker"
)

func main() {
	os.Exit(run())
}

func run() int {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	baseURL, err := installFault(os.Getenv("CONFORMANCE_FAULT"), os.Getenv("CELLO_ORCHESTRATOR_URL"))
	if err != nil {
		log.Error("conformance worker", "error", err)
		return worker.ExitError
	}
	// One registration with capacity 1: the runner expects exactly one worker, so no Limit.
	return worker.Main(worker.Options{BaseURL: baseURL, Capacity: 1, Logger: log}, register)
}

func register(w *worker.Worker) {
	w.Handle("echo", func(_ context.Context, t worker.Task) (any, error) {
		return t.Input, nil
	})
	w.Handle("fail", func(context.Context, worker.Task) (any, error) {
		return nil, errors.New("boom")
	})
	w.Handle("fatal", func(context.Context, worker.Task) (any, error) {
		return nil, worker.NonRetryable(errors.New("fatal"))
	})
	w.Handle("flaky", func(_ context.Context, t worker.Task) (any, error) {
		if t.Attempt == 1 {
			return nil, &worker.RetryError{Err: errors.New("flaky")}
		}
		return map[string]any{"attempt": t.Attempt}, nil
	})
	worker.Register(w, "sleep", func(ctx context.Context, in sleepInput) (map[string]any, error) {
		timer := time.NewTimer(time.Duration(in.Seconds * float64(time.Second)))
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			return map[string]any{"slept": in.Seconds}, nil
		}
	})
}

// sleepInput is the input of the sleep task; the handler ends at once when its context does.
type sleepInput struct {
	Seconds float64 `json:"seconds"`
}

package worker_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/cellodotdev/cello-sdk-go/worker"
	"github.com/cellodotdev/cello-sdk-go/worker/workertest"
)

// sentinel stands for task data that must never reach a reported error message.
const sentinel = "SENTINEL-4F2A"

type countInput struct{ N int }

func TestSentinelInputThatDoesNotDecode(t *testing.T) {
	tests := []struct {
		name        string
		input       any
		byReference bool // the poll response cannot carry invalid JSON, a fetched input can
		detail      string
	}{
		{"wrong type", json.RawMessage(`{"N":"` + sentinel + `"}`), false, "type error at offset"},
		{"syntax error", json.RawMessage(sentinel), true, "syntax error at offset"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var logs syncBuffer
				o := workertest.NewOrchestrator(workertest.WithPayloadLimits(1<<20, 1<<20))
				stop := startWorker(t, o, worker.Options{Logger: slog.New(slog.NewJSONHandler(&logs, nil))}, func(w *worker.Worker) {
					worker.Register(w, "count", func(context.Context, countInput) (int, error) { return 0, nil })
				})
				o.Enqueue(workertest.Task{Name: "count", Input: tt.input, InputByReference: tt.byReference})
				res := waitResults(t, o, 1)[0]
				if err := stop(); err != nil {
					t.Fatal(err)
				}
				if res.Status != "failed" || !res.NonRetryable() {
					t.Fatalf("result = %+v, want a non-retryable failure", res)
				}
				if strings.Contains(res.Error, sentinel) {
					t.Fatalf("error message %q contains the task input", res.Error)
				}
				for _, want := range []string{"task count", "worker_test.countInput", tt.detail} {
					if !strings.Contains(res.Error, want) {
						t.Fatalf("error message %q lacks %q", res.Error, want)
					}
				}
				if !strings.Contains(logs.String(), "input does not decode") {
					t.Fatalf("log lacks the decode failure: %s", logs.String())
				}
			})
		})
	}
}

func TestSentinelPanicValueStaysInTheLog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs syncBuffer
		o := workertest.NewOrchestrator()
		stop := startWorker(t, o, worker.Options{Logger: slog.New(slog.NewJSONHandler(&logs, nil))}, func(w *worker.Worker) {
			w.Handle("boom", func(context.Context, worker.Task) (any, error) { panic(fmt.Sprint("bad input ", sentinel)) })
		})
		o.Enqueue(workertest.Task{Name: "boom"})
		res := waitResults(t, o, 1)[0]
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(res.Error, sentinel) || res.Error != "panic: value of type string" {
			t.Fatalf("error message = %q, want the panic's type only", res.Error)
		}
		if !strings.Contains(logs.String(), sentinel) || !strings.Contains(logs.String(), "handler panicked") {
			t.Fatalf("log = %s, want the panic value and the stack logged", logs.String())
		}
	})
}

func TestSentinelOutputThatDoesNotEncode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) {
			w.Handle("raw", func(context.Context, worker.Task) (any, error) { return json.RawMessage(sentinel), nil })
		})
		o.Enqueue(workertest.Task{Name: "raw"})
		res := waitResults(t, o, 1)[0]
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if res.Status != "failed" || strings.Contains(res.Error, sentinel) {
			t.Fatalf("result = %+v, want a failure without the output", res)
		}
	})
}

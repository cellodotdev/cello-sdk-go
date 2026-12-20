package worker_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/cellodotdev/cello-sdk-go/worker"
	"github.com/cellodotdev/cello-sdk-go/worker/workertest"
)

type scoreInput struct {
	User  string `json:"user"`
	Count int    `json:"count"`
}

type scoreOutput struct {
	Score int `json:"score"`
}

func TestTypedHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		var got atomic.Value
		stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) {
			worker.Register(w, "score", func(_ context.Context, in scoreInput) (scoreOutput, error) {
				got.Store(in)
				return scoreOutput{Score: in.Count * 2}, nil
			})
		})
		// The extra field is ignored.
		o.Enqueue(workertest.Task{Name: "score", Input: json.RawMessage(`{"user":"ada","count":21,"extra":true}`)})
		res := waitResults(t, o, 1)[0]
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if in, _ := got.Load().(scoreInput); in != (scoreInput{User: "ada", Count: 21}) {
			t.Fatalf("handler input = %+v, want ada and 21", in)
		}
		var out scoreOutput
		if err := res.DecodeOutput(&out); err != nil || out.Score != 42 {
			t.Fatalf("output = %s (%v), want score 42", res.Output, err)
		}
	})
}

func TestTypedHandlerFailures(t *testing.T) {
	tests := []struct {
		name         string
		input        any
		register     func(w *worker.Worker)
		wantPrefix   string
		wantNonRetry bool
	}{
		{
			name: "input of the wrong type", input: map[string]string{"count": "many"},
			register: func(w *worker.Worker) {
				worker.Register(w, "score", func(context.Context, scoreInput) (scoreOutput, error) { return scoreOutput{}, nil })
			},
			wantPrefix: "task score: input does not decode as worker_test.scoreInput: type error at offset", wantNonRetry: true,
		},
		{
			name: "output that cannot be encoded", input: scoreInput{},
			register: func(w *worker.Worker) {
				worker.Register(w, "score", func(context.Context, scoreInput) (struct{ F func() }, error) {
					return struct{ F func() }{F: func() {}}, nil
				})
			},
			wantPrefix: "encode output: struct { F func() } does not encode as JSON",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				o := workertest.NewOrchestrator()
				stop := startWorker(t, o, worker.Options{}, tt.register)
				o.Enqueue(workertest.Task{Name: "score", Input: tt.input})
				res := waitResults(t, o, 1)[0]
				if err := stop(); err != nil {
					t.Fatal(err)
				}
				if res.Status != "failed" || !strings.HasPrefix(res.Error, tt.wantPrefix) || res.NonRetryable() != tt.wantNonRetry {
					t.Fatalf("result = %+v, want failed with message %q..., non-retryable %v", res, tt.wantPrefix, tt.wantNonRetry)
				}
			})
		})
	}
}

func TestRawHandlerGetsInputBytesUnchanged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const input = `{"z":1,"a":[3,2,1],"s":"é\u00e9"}` // key order and escapes survive only if nothing re-encodes it
		o := workertest.NewOrchestrator()
		var got atomic.Value
		stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) {
			w.Handle("raw", func(_ context.Context, task worker.Task) (any, error) {
				got.Store(string(task.Input))
				return task.Input, nil
			})
		})
		o.Enqueue(workertest.Task{Name: "raw", Input: json.RawMessage(input)})
		res := waitResults(t, o, 1)[0]
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if got.Load() != input || string(res.Output) != input {
			t.Fatalf("handler saw %v and reported %s, want %s unchanged", got.Load(), res.Output, input)
		}
	})
}

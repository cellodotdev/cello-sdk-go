package worker_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cellodotdev/cello-sdk-go/worker"
	"github.com/cellodotdev/cello-sdk-go/worker/workertest"
)

// waitLimit bounds every wait in virtual time, so a missing event fails the test quickly.
const waitLimit = time.Minute

// handle controls a running worker.
type handle struct {
	cancel context.CancelFunc
	done   chan error
}

// Stop cancels Run and waits for it to return; it reports Run's error.
func (h *handle) Stop() error {
	h.cancel()
	return h.Wait()
}

// Wait waits for Run to return.
func (h *handle) Wait() error { return <-h.done }

// startWorker builds a worker against o, lets register bind its handlers and runs it. The returned
// stop function cancels Run and waits for it to return; it reports Run's error.
func startWorker(t *testing.T, o *workertest.Orchestrator, opts worker.Options, register func(w *worker.Worker)) (stop func() error) {
	t.Helper()
	return startHandle(t, o, opts, register).Stop
}

// startHandle is startWorker for tests that cancel and wait separately.
func startHandle(t *testing.T, o *workertest.Orchestrator, opts worker.Options, register func(w *worker.Worker)) *handle {
	t.Helper()
	opts.BaseURL, opts.HTTPClient = o.URL(), o.Client()
	if opts.Name == "" {
		opts.Name = "test-worker"
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	w, err := worker.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	register(w)
	ctx, cancel := context.WithCancel(t.Context())
	h := &handle{cancel: cancel, done: make(chan error, 1)}
	go func() { h.done <- w.Run(ctx) }()
	return h
}

// waitResults waits for n results or fails the test.
func waitResults(t *testing.T, o *workertest.Orchestrator, n int) []workertest.Result {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), waitLimit)
	defer cancel()
	res, err := o.WaitResults(ctx, n)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// waitFor polls cond in virtual time until it holds or fails the test.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitLimit)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// requests returns the requests whose method matches and whose path ends in suffix.
func requests(o *workertest.Orchestrator, method, suffix string) []workertest.Request {
	var out []workertest.Request
	for _, r := range o.Requests() {
		if r.Method == method && strings.HasSuffix(r.Path, suffix) {
			out = append(out, r)
		}
	}
	return out
}

// echo is a handler that returns its input.
func echo(_ context.Context, t worker.Task) (any, error) { return t.Input, nil }

// order returns the index of the first request whose method matches and whose path ends in suffix,
// or -1.
func order(o *workertest.Orchestrator, method, suffix string) int {
	for i, r := range o.Requests() {
		if r.Method == method && strings.HasSuffix(r.Path, suffix) {
			return i
		}
	}
	return -1
}

// syncBuffer is a log destination that tests can read while the worker still writes to it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *syncBuffer) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Len()
}

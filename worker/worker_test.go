package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	cello "github.com/cellodotdev/cello-sdk-go"
	"github.com/cellodotdev/cello-sdk-go/worker"
	"github.com/cellodotdev/cello-sdk-go/worker/workertest"
)

func TestRunReportsSucceededResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) {
			w.Handle("echo", func(_ context.Context, task worker.Task) (any, error) {
				return map[string]any{"got": task.Input, "attempt": task.Attempt}, nil
			})
		})
		o.Enqueue(workertest.Task{Name: "echo", Input: map[string]int{"n": 1}})
		res := waitResults(t, o, 1)[0]
		if err := stop(); err != nil {
			t.Fatal(err)
		}

		if !res.Succeeded() || string(res.Output) != `{"attempt":1,"got":{"n":1}}` {
			t.Fatalf("result = %+v, want succeeded with the handler output", res)
		}
		const wantRegister = `{"capacity":1,"lifecycle":"long-running","name":"test-worker","protocolVersions":["1.0","1.1"],"tasks":["echo"]}`
		if got := o.Requests()[0]; got.Method != http.MethodPost || got.Path != "/v1/workers" || string(got.Body) != wantRegister {
			t.Fatalf("first request = %s %s %s, want POST /v1/workers %s", got.Method, got.Path, got.Body, wantRegister)
		}
	})
}

func TestHandlerFailuresAreReported(t *testing.T) {
	tests := []struct {
		name    string
		handler worker.Handler
		task    string
		want    string
	}{
		{"error", func(context.Context, worker.Task) (any, error) { return nil, errors.New("boom") }, "work", "boom"},
		{"panic", func(context.Context, worker.Task) (any, error) { panic("boom") }, "work", "panic: value of type string"},
		{"unencodable output", func(context.Context, worker.Task) (any, error) { return func() {}, nil }, "work", "encode output: func() does not encode as JSON"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				o := workertest.NewOrchestrator()
				stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) {
					w.Handle("work", tt.handler)
					w.Handle("echo", echo)
				})
				o.Enqueue(workertest.Task{Name: tt.task})
				o.Enqueue(workertest.Task{Name: "echo", Input: "after"})
				res := waitResults(t, o, 2)
				if err := stop(); err != nil {
					t.Fatal(err)
				}
				if res[0].Status != "failed" || res[0].Error != tt.want {
					t.Fatalf("first result = %+v, want failed with %q", res[0], tt.want)
				}
				if !res[1].Succeeded() || string(res[1].Output) != `"after"` {
					t.Fatalf("second result = %+v, want the worker to keep polling and succeed", res[1])
				}
			})
		})
	}
}

func TestSessionLossRegistersAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) { w.Handle("echo", echo) })
		o.Enqueue(workertest.Task{Name: "echo", Input: 1})
		waitResults(t, o, 1)

		o.ForgetWorkers()
		waitFor(t, "second registration", func() bool { return len(o.Registrations()) == 2 })
		o.Enqueue(workertest.Task{Name: "echo", Input: 2})
		res := waitResults(t, o, 2)
		if err := stop(); err != nil {
			t.Fatal(err)
		}

		regs := o.Registrations()
		if regs[0].WorkerID == regs[1].WorkerID {
			t.Fatalf("worker ids = %q and %q, want a new id", regs[0].WorkerID, regs[1].WorkerID)
		}
		if res[0].WorkerID != regs[0].WorkerID || res[1].WorkerID != regs[1].WorkerID {
			t.Fatalf("results came from %q and %q, want %q then %q", res[0].WorkerID, res[1].WorkerID, regs[0].WorkerID, regs[1].WorkerID)
		}
	})
}

func TestResultDelivery(t *testing.T) {
	tests := []struct {
		name         string
		status       int
		failures     int
		wantRequests int
		wantResults  int
	}{
		{"5xx is retried until it succeeds", http.StatusInternalServerError, 2, 3, 1},
		{"409 is sent once and dropped", http.StatusConflict, 1, 1, 0},
		{"400 is sent once and dropped", http.StatusBadRequest, 1, 1, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				o := workertest.NewOrchestrator()
				o.FailNext(http.MethodPost, "/result", tt.failures, tt.status)
				// Capacity 2: the fake keeps the task of a refused result assigned, which would hold the poll.
				stop := startWorker(t, o, worker.Options{Capacity: 2}, func(w *worker.Worker) { w.Handle("echo", echo) })
				o.Enqueue(workertest.Task{Name: "echo", Input: 1})
				// A second task proves the worker went on after dropping the first result.
				o.Enqueue(workertest.Task{Name: "echo", Input: 2})
				waitFor(t, "both results sent", func() bool { return len(requests(o, http.MethodPost, "/result")) >= tt.wantRequests+1 })
				if err := stop(); err != nil {
					t.Fatal(err)
				}
				if got := len(requests(o, http.MethodPost, "/result")); got != tt.wantRequests+1 {
					t.Fatalf("result requests = %d, want %d", got, tt.wantRequests+1)
				}
				if got := len(o.Results()); got != tt.wantResults+1 {
					t.Fatalf("recorded results = %d, want %d", got, tt.wantResults+1)
				}
			})
		})
	}
}

func TestHeartbeatListsActiveTasks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		release := make(chan struct{})
		stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) {
			w.Handle("block", func(context.Context, worker.Task) (any, error) {
				<-release
				return "done", nil
			})
		})
		id := o.Enqueue(workertest.Task{Name: "block"})
		waitFor(t, "a heartbeat naming the task", func() bool {
			for _, r := range requests(o, http.MethodPost, "/heartbeat") {
				var body struct {
					ActiveTaskIDs []string `json:"activeTaskIds"`
				}
				if json.Unmarshal(r.Body, &body) == nil && len(body.ActiveTaskIDs) == 1 && body.ActiveTaskIDs[0] == id {
					return true
				}
			}
			return false
		})
		close(release)
		waitResults(t, o, 1)
		if err := stop(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestRegisterRetriesUnavailableOrchestrator(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		o.FailNext(http.MethodPost, "/v1/workers", 2, http.StatusServiceUnavailable)
		started := time.Now()
		stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) { w.Handle("echo", echo) })
		waitFor(t, "registration", func() bool { return len(o.Registrations()) == 1 })
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if got := len(requests(o, http.MethodPost, "/v1/workers")); got != 3 {
			t.Fatalf("register requests = %d, want 3", got)
		}
		if elapsed := time.Since(started); elapsed < 3*time.Second {
			t.Fatalf("registered after %v, want backoff of 1s then 2s", elapsed)
		}
	})
}

func TestRegisterRejectionIsFatal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		o.FailNext(http.MethodPost, "/v1/workers", 1, http.StatusBadRequest)
		stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) { w.Handle("echo", echo) })
		time.Sleep(time.Minute)
		err := stop()
		var ce *cello.Error
		if !errors.As(err, &ce) || ce.Status != http.StatusBadRequest {
			t.Fatalf("Run error = %v, want a *cello.Error with status 400", err)
		}
		if got := len(requests(o, http.MethodPost, "/v1/workers")); got != 1 {
			t.Fatalf("register requests = %d, want 1 (a 400 is not retried)", got)
		}
	})
}

func TestRunRejectsBadRegistrationsBeforeAnyRequest(t *testing.T) {
	long := strings.Repeat("a", 64)
	tests := []struct {
		name     string
		register func(w *worker.Worker)
		run      int
		want     string
	}{
		{"no handlers", func(*worker.Worker) {}, 1, "no handlers registered"},
		{"invalid name", func(w *worker.Worker) { w.Handle("Not Valid", echo) }, 1, `worker: handle "Not Valid"`},
		{"name too long", func(w *worker.Worker) { w.Handle(long, echo) }, 1, "worker: handle"},
		{"duplicate", func(w *worker.Worker) { w.Handle("a", echo); w.Handle("a", echo) }, 1, `worker: handle "a": a handler is already registered`},
		{"nil handler", func(w *worker.Worker) { w.Handle("a", nil) }, 1, "handler is nil"},
		{"run twice", func(w *worker.Worker) { w.Handle("a", echo) }, 2, "Run called twice"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := workertest.NewOrchestrator()
			w, err := worker.New(worker.Options{BaseURL: o.URL(), HTTPClient: o.Client()})
			if err != nil {
				t.Fatal(err)
			}
			tt.register(w)
			ctx, cancel := context.WithCancel(t.Context())
			cancel() // a valid Run would end at once
			for range tt.run {
				err = w.Run(ctx)
			}
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("Run error = %v, want it to contain %q", err, tt.want)
			}
			if tt.run == 1 && len(o.Requests()) != 0 {
				t.Fatalf("Run sent %d requests, want none", len(o.Requests()))
			}
		})
	}
}

func TestHandleAfterRunIsIgnored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		var late atomic.Bool
		stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) {
			w.Handle("a", echo)
			time.AfterFunc(time.Second, func() {
				w.Handle("late", func(context.Context, worker.Task) (any, error) { late.Store(true); return nil, nil })
			})
		})
		time.Sleep(5 * time.Second)
		if err := stop(); err != nil {
			t.Fatalf("Run error = %v, want nil: a late Handle changes nothing", err)
		}
		if regs := o.Registrations(); len(regs) != 1 || len(regs[0].Tasks) != 1 || late.Load() {
			t.Fatalf("registrations = %+v, want only task a", regs)
		}
	})
}

func TestNewValidatesOptions(t *testing.T) {
	t.Setenv("CELLO_ORCHESTRATOR_URL", "")
	tests := []struct {
		name string
		o    worker.Options
		want string
	}{
		{"missing URL", worker.Options{}, "CELLO_ORCHESTRATOR_URL is not set"},
		{"bad scheme", worker.Options{BaseURL: "ftp://x"}, "scheme must be http or https"},
		{"no host", worker.Options{BaseURL: "http://"}, "host is empty"},
		{"unknown lifecycle", worker.Options{BaseURL: "http://x", Lifecycle: "forever"}, `unknown lifecycle "forever"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := worker.New(tt.o)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("New error = %v, want it to contain %q", err, tt.want)
			}
		})
	}
}

func TestPayloadReferences(t *testing.T) {
	const maxInline = 256
	big := strings.Repeat("x", 300) // encodes to 302 bytes, above maxInline
	// The result body wraps the output in 32 bytes ({"status":"succeeded","output":...}), and the
	// orchestrator caps request bodies at maxInline: this output makes a body of exactly maxInline.
	exact := strings.Repeat("x", maxInline-32-2)
	over := exact + "y"
	tests := []struct {
		name       string
		maxPayload int64
		input      any
		output     any
		fail       func(o *workertest.Orchestrator)
		wantRan    bool
		wantPuts   int
		wantGets   int
		check      func(t *testing.T, res []workertest.Result, id string)
	}{
		{
			name: "input reference is fetched before the handler runs", maxPayload: 1024, input: big, output: "done",
			wantRan: true, wantGets: 1,
			check: func(t *testing.T, res []workertest.Result, _ string) {
				if string(res[0].Output) != `"done"` {
					t.Fatalf("output = %s", res[0].Output)
				}
			},
		},
		{
			name: "missing input object drops the task without a result", maxPayload: 1024, input: big, output: "done",
			fail:     func(o *workertest.Orchestrator) { o.FailNext(http.MethodGet, "/input", 1, http.StatusNotFound) },
			wantGets: 1,
		},
		{
			name: "input no longer assigned drops the task without a result", maxPayload: 1024, input: big, output: "done",
			fail:     func(o *workertest.Orchestrator) { o.FailNext(http.MethodGet, "/input", 1, http.StatusConflict) },
			wantGets: 1,
		},
		{
			name: "large output is uploaded and reported by reference", maxPayload: 1024, output: big, wantRan: true, wantPuts: 1,
			check: func(t *testing.T, res []workertest.Result, id string) {
				if res[0].OutputRef != "tasks/"+id+"/output" || string(res[0].Output) != `"`+big+`"` {
					t.Fatalf("result = %+v, want the uploaded output by reference", res[0])
				}
			},
		},
		{
			name: "orchestrator refusing the upload fails the task without retry", maxPayload: 1024, output: big, wantRan: true, wantPuts: 1,
			fail: func(o *workertest.Orchestrator) {
				o.FailNext(http.MethodPut, "/output", 1, http.StatusRequestEntityTooLarge)
			},
			check: func(t *testing.T, res []workertest.Result, _ string) {
				const want = "output of 302 bytes exceeds the orchestrator's payload limit"
				if res[0].Status != "failed" || res[0].Error != want || !res[0].NonRetryable() {
					t.Fatalf("result = %+v, want non-retryable failed with %q", res[0], want)
				}
			},
		},
		{name: "output within the inline limit stays inline", maxPayload: 1024, output: "done", wantRan: true},
		{
			name: "result body at the body cap stays inline", maxPayload: 1024, output: exact, wantRan: true,
			check: func(t *testing.T, res []workertest.Result, _ string) {
				if string(res[0].Output) != `"`+exact+`"` || res[0].OutputRef != "" {
					t.Fatalf("result = %+v, want the output inline", res[0])
				}
			},
		},
		{
			name: "result body one byte over the body cap goes by reference", maxPayload: 1024, output: over, wantRan: true, wantPuts: 1,
			check: func(t *testing.T, res []workertest.Result, id string) {
				if res[0].OutputRef != "tasks/"+id+"/output" {
					t.Fatalf("result = %+v, want the output by reference", res[0])
				}
			},
		},
		{
			name: "output over the body cap fails without retry when the orchestrator stores no payloads", maxPayload: 0, output: big, wantRan: true,
			check: func(t *testing.T, res []workertest.Result, _ string) {
				const want = "output of 302 bytes exceeds the orchestrator's body limit of 256 bytes, and it stores no payloads"
				if res[0].Status != "failed" || res[0].Error != want || !res[0].NonRetryable() {
					t.Fatalf("result = %+v, want non-retryable failed with %q", res[0], want)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				o := workertest.NewOrchestrator(workertest.WithPayloadLimits(maxInline, tt.maxPayload))
				if tt.fail != nil {
					tt.fail(o)
				}
				var ran atomic.Bool
				var gotInput atomic.Value
				stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) {
					w.Handle("work", func(_ context.Context, task worker.Task) (any, error) {
						ran.Store(true)
						gotInput.Store(string(task.Input))
						return tt.output, nil
					})
				})
				id := o.Enqueue(workertest.Task{Name: "work", Input: tt.input})
				if tt.wantRan {
					waitFor(t, "the task to end", func() bool { return len(o.Results()) > 0 })
				} else {
					waitFor(t, "the task to be dropped", func() bool { return len(requests(o, http.MethodGet, "/input")) == tt.wantGets })
					time.Sleep(10 * time.Second)
				}
				if err := stop(); err != nil {
					t.Fatal(err)
				}
				if ran.Load() != tt.wantRan {
					t.Fatalf("handler ran = %v, want %v", ran.Load(), tt.wantRan)
				}
				if got := len(requests(o, http.MethodPut, "/output")); got != tt.wantPuts {
					t.Fatalf("output uploads = %d, want %d", got, tt.wantPuts)
				}
				if got := len(requests(o, http.MethodGet, "/input")); got != tt.wantGets {
					t.Fatalf("input fetches = %d, want %d", got, tt.wantGets)
				}
				if !tt.wantRan && len(o.Results()) != 0 {
					t.Fatalf("results = %+v, want none", o.Results())
				}
				if tt.name == "input reference is fetched before the handler runs" && gotInput.Load() != `"`+big+`"` {
					t.Fatalf("handler input = %v, want the fetched input", gotInput.Load())
				}
				if tt.check != nil {
					tt.check(t, o.Results(), id)
				}
			})
		})
	}
}

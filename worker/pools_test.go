package worker_test

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cellodotdev/cello-sdk-go/worker"
	"github.com/cellodotdev/cello-sdk-go/worker/workertest"
)

func TestCapacityFromEnvironment(t *testing.T) {
	t.Setenv("CELLO_WORKER_CAPACITY", "4")
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		// The code value loses against the environment.
		stop := startWorker(t, o, worker.Options{Capacity: 2}, func(w *worker.Worker) { w.Handle("echo", echo) })
		waitFor(t, "registration", func() bool { return len(o.Registrations()) == 1 })
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if got := o.Registrations()[0].Capacity; got != 4 {
			t.Fatalf("registered capacity = %d, want 4 from CELLO_WORKER_CAPACITY", got)
		}
	})
}

func TestCapacityValidation(t *testing.T) {
	tests := []struct {
		name string
		env  string
		opt  int
		want string
	}{
		{"environment zero", "0", 0, "CELLO_WORKER_CAPACITY"},
		{"environment too large", "1025", 0, "1 to 1024"},
		{"environment not a number", "many", 0, "CELLO_WORKER_CAPACITY"},
		{"option negative", "", -1, "capacity -1 is outside 1 to 1024"},
		{"option too large", "", 1025, "capacity 1025 is outside 1 to 1024"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("CELLO_WORKER_CAPACITY", tt.env)
			_, err := worker.New(worker.Options{BaseURL: "http://orchestrator.test", Capacity: tt.opt})
			if err == nil || !strings.Contains(err.Error(), tt.want) || !strings.Contains(err.Error(), "1 to 1024") {
				t.Fatalf("New error = %v, want it to contain %q and the range", err, tt.want)
			}
		})
	}
}

func TestLimitsBoundConcurrencyPerTask(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		var mu sync.Mutex
		var running, peak [2]int
		body := func(i int) worker.Handler {
			return func(context.Context, worker.Task) (any, error) {
				mu.Lock()
				running[i]++
				peak[i] = max(peak[i], running[i])
				mu.Unlock()
				time.Sleep(time.Second)
				mu.Lock()
				running[i]--
				mu.Unlock()
				return nil, nil
			}
		}
		stop := startWorker(t, o, worker.Options{Capacity: 8}, func(w *worker.Worker) {
			w.Handle("a", body(0), worker.Limit(1))
			w.Handle("b", body(1), worker.Limit(3))
		})
		for range 10 {
			o.Enqueue(workertest.Task{Name: "a"})
			o.Enqueue(workertest.Task{Name: "b"})
		}
		waitResults(t, o, 20)
		if err := stop(); err != nil {
			t.Fatal(err)
		}

		if peak[0] != 1 || peak[1] != 3 {
			t.Fatalf("peak concurrency = %d for a and %d for b, want 1 and 3", peak[0], peak[1])
		}
		regs := o.Registrations()
		slices.SortFunc(regs, func(x, y workertest.Registration) int { return strings.Compare(x.Tasks[0], y.Tasks[0]) })
		if len(regs) != 2 || !slices.Equal(regs[0].Tasks, []string{"a"}) || regs[0].Capacity != 1 ||
			!slices.Equal(regs[1].Tasks, []string{"b"}) || regs[1].Capacity != 3 {
			t.Fatalf("registrations = %+v, want {a, capacity 1} and {b, capacity 3}", regs)
		}
		if regs[0].Name != regs[1].Name {
			t.Fatalf("registration names = %q and %q, want one worker name", regs[0].Name, regs[1].Name)
		}
	})
}

func TestUnlimitedTasksShareOnePool(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		stop := startWorker(t, o, worker.Options{Capacity: 5}, func(w *worker.Worker) {
			w.Handle("a", echo)
			w.Handle("b", echo)
			w.Handle("c", echo, worker.Limit(2))
		})
		waitFor(t, "both registrations", func() bool { return len(o.Registrations()) == 2 })
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		regs := o.Registrations()
		slices.SortFunc(regs, func(x, y workertest.Registration) int { return strings.Compare(x.Tasks[0], y.Tasks[0]) })
		if !slices.Equal(regs[0].Tasks, []string{"a", "b"}) || regs[0].Capacity != 5 || !slices.Equal(regs[1].Tasks, []string{"c"}) || regs[1].Capacity != 2 {
			t.Fatalf("registrations = %+v, want {a b, capacity 5} and {c, capacity 2}", regs)
		}
	})
}

func TestRunRejectsBadLimits(t *testing.T) {
	tests := []struct {
		name     string
		register func(w *worker.Worker)
		want     string
	}{
		{"zero", func(w *worker.Worker) { w.Handle("a", echo, worker.Limit(0)) }, "limit 0 is outside 1 to 1024"},
		{"too large", func(w *worker.Worker) { w.Handle("a", echo, worker.Limit(1025)) }, "limit 1025 is outside 1 to 1024"},
		{"typed handler", func(w *worker.Worker) {
			worker.Register(w, "a", func(context.Context, int) (int, error) { return 0, nil }, worker.Limit(-3))
		}, "limit -3"},
		{"more names than a registration holds", func(w *worker.Worker) {
			for i := range 65 {
				w.Handle("task-"+strings.Repeat("x", i%5)+string(rune('a'+i/26))+string(rune('a'+i%26)), echo)
			}
		}, "at most 64 fit"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := workertest.NewOrchestrator()
			w, err := worker.New(worker.Options{BaseURL: o.URL(), HTTPClient: o.Client()})
			if err != nil {
				t.Fatal(err)
			}
			tt.register(w)
			err = w.Run(t.Context())
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("Run error = %v, want it to contain %q", err, tt.want)
			}
			if len(o.Requests()) != 0 {
				t.Fatalf("Run sent %d requests, want none", len(o.Requests()))
			}
		})
	}
}

// registrationBody decodes the body of the one registration request.
func registrationBody(t *testing.T, o *workertest.Orchestrator) map[string]any {
	t.Helper()
	reqs := requests(o, "POST", "/v1/workers")
	if len(reqs) != 1 {
		t.Fatalf("registration requests = %d, want 1", len(reqs))
	}
	var body map[string]any
	if err := json.Unmarshal(reqs[0].Body, &body); err != nil {
		t.Fatal(err)
	}
	return body
}

func TestScopeFromEnvironmentIsRegistered(t *testing.T) {
	t.Setenv("CELLO_WORKER_NAMESPACE", "shop")
	t.Setenv("CELLO_WORKER_PIPELINE", "checkout")
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) { w.Handle("echo", echo) })
		waitFor(t, "registration", func() bool { return len(o.Registrations()) == 1 })
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		scope, _ := registrationBody(t, o)["scope"].(map[string]any)
		if scope["namespace"] != "shop" || scope["pipeline"] != "checkout" {
			t.Fatalf("registered scope = %v, want namespace shop and pipeline checkout", scope)
		}
	})
}

func TestScopeOptionIsRegistered(t *testing.T) {
	t.Setenv("CELLO_WORKER_NAMESPACE", "")
	t.Setenv("CELLO_WORKER_PIPELINE", "")
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		opts := worker.Options{Scope: &worker.Scope{Namespace: "shop", Pipeline: "checkout"}}
		stop := startWorker(t, o, opts, func(w *worker.Worker) { w.Handle("echo", echo) })
		waitFor(t, "registration", func() bool { return len(o.Registrations()) == 1 })
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		scope, _ := registrationBody(t, o)["scope"].(map[string]any)
		if scope["namespace"] != "shop" || scope["pipeline"] != "checkout" {
			t.Fatalf("registered scope = %v, want namespace shop and pipeline checkout", scope)
		}
	})
}

func TestUnscopedRegistrationOmitsScope(t *testing.T) {
	t.Setenv("CELLO_WORKER_NAMESPACE", "")
	t.Setenv("CELLO_WORKER_PIPELINE", "")
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) { w.Handle("echo", echo) })
		waitFor(t, "registration", func() bool { return len(o.Registrations()) == 1 })
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if _, ok := registrationBody(t, o)["scope"]; ok {
			t.Fatal("registration carries a scope without CELLO_WORKER_NAMESPACE and CELLO_WORKER_PIPELINE")
		}
	})
}

func TestScopeNeedsBothVariables(t *testing.T) {
	tests := []struct {
		name      string
		namespace string
		pipeline  string
	}{
		{"namespace only", "shop", ""},
		{"pipeline only", "", "checkout"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("CELLO_WORKER_NAMESPACE", tt.namespace)
			t.Setenv("CELLO_WORKER_PIPELINE", tt.pipeline)
			_, err := worker.New(worker.Options{BaseURL: "http://orchestrator.test"})
			const want = "CELLO_WORKER_NAMESPACE and CELLO_WORKER_PIPELINE must be set together"
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("New error = %v, want it to contain %q", err, want)
			}
		})
	}
}

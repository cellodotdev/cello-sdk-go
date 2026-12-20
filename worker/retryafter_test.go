package worker_test

import (
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cellodotdev/cello-sdk-go/worker"
	"github.com/cellodotdev/cello-sdk-go/worker/workertest"
)

// gaps returns the time between consecutive requests.
func gaps(reqs []workertest.Request) []time.Duration {
	var out []time.Duration
	for i := 1; i < len(reqs); i++ {
		out = append(out, reqs[i].At.Sub(reqs[i-1].At))
	}
	return out
}

func TestPollRetryAfterIsHonoured(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		o.FailNextRetryAfter(http.MethodPost, "/poll", 1, http.StatusServiceUnavailable, 5)
		stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) { w.Handle("echo", echo) })
		waitFor(t, "second poll", func() bool { return len(requests(o, http.MethodPost, "/poll")) >= 2 })
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		polls := requests(o, http.MethodPost, "/poll")
		if got := polls[1].At.Sub(polls[0].At); got < 5*time.Second {
			t.Fatalf("second poll came %v after the failed one, want at least the announced 5s", got)
		}
		if got := len(o.Registrations()); got != 1 {
			t.Fatalf("registrations = %d, want 1: a 503 does not lose the session", got)
		}
	})
}

func TestPollWithoutRetryAfterUsesTheCodeDefault(t *testing.T) {
	tests := []struct {
		name   string
		path   string
		status int
		want   time.Duration
	}{
		{"shutting down", "/poll", http.StatusServiceUnavailable, time.Second},
		{"bad gateway", "/poll", http.StatusBadGateway, time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				o := workertest.NewOrchestrator()
				o.FailNextRetryAfter(http.MethodPost, tt.path, 1, tt.status, -1)
				stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) { w.Handle("echo", echo) })
				waitFor(t, "second poll", func() bool { return len(requests(o, http.MethodPost, "/poll")) >= 2 })
				if err := stop(); err != nil {
					t.Fatal(err)
				}
				polls := requests(o, http.MethodPost, "/poll")
				if got := polls[1].At.Sub(polls[0].At); got != tt.want {
					t.Fatalf("second poll came %v after the failed one, want %v", got, tt.want)
				}
			})
		})
	}
}

func TestRegisterRetryAfterIsHonoured(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		o.FailNextRetryAfter(http.MethodPost, "/v1/workers", 1, http.StatusServiceUnavailable, 5)
		stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) { w.Handle("echo", echo) })
		waitFor(t, "registration", func() bool { return len(o.Registrations()) == 1 })
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		reg := requests(o, http.MethodPost, "/v1/workers")
		if got := reg[1].At.Sub(reg[0].At); got < 5*time.Second {
			t.Fatalf("second registration came %v after the failed one, want at least 5s", got)
		}
	})
}

func TestHeartbeatRetryAfterIsHonoured(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator() // heartbeat interval 1s
		o.FailNextRetryAfter(http.MethodPost, "/heartbeat", 1, http.StatusServiceUnavailable, 5)
		stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) { w.Handle("echo", echo) })
		waitFor(t, "second heartbeat", func() bool { return len(requests(o, http.MethodPost, "/heartbeat")) >= 2 })
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		beats := requests(o, http.MethodPost, "/heartbeat")
		if got := beats[1].At.Sub(beats[0].At); got < 5*time.Second {
			t.Fatalf("second heartbeat came %v after the failed one, want at least 5s", got)
		}
	})
}

func TestResultRetryAfterDoesNotUseUpAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		o.FailNextRetryAfter(http.MethodPost, "/result", 5, http.StatusServiceUnavailable, 3)
		stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) { w.Handle("echo", echo) })
		o.Enqueue(workertest.Task{Name: "echo", Input: 1})
		waitResults(t, o, 1)
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		reqs := requests(o, http.MethodPost, "/result")
		if len(reqs) != 6 {
			t.Fatalf("result requests = %d, want 6: five announced waits, then the accepted one", len(reqs))
		}
		for i, gap := range gaps(reqs) {
			if gap < 3*time.Second {
				t.Fatalf("result request %d came %v after the previous, want at least the announced 3s", i+2, gap)
			}
		}
	})
}

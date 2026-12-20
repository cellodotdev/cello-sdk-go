package worker_test

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	cello "github.com/cellodotdev/cello-sdk-go"
	"github.com/cellodotdev/cello-sdk-go/worker"
	"github.com/cellodotdev/cello-sdk-go/worker/workertest"
)

const testToken = "s3cr3t-token-value"

func TestWorkerSendsBearerToken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		stop := startWorker(t, o, worker.Options{Credentials: cello.StaticToken(testToken)}, func(w *worker.Worker) { w.Handle("echo", echo) })
		o.Enqueue(workertest.Task{Name: "echo", Input: 1})
		waitResults(t, o, 1)
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		for _, r := range o.Requests() {
			if got := r.Header.Get("Authorization"); got != "Bearer "+testToken {
				t.Fatalf("%s %s sent Authorization %q, want the bearer token", r.Method, r.Path, got)
			}
		}
	})
}

func TestWorkerReadsEnvironmentCredentials(t *testing.T) {
	t.Setenv("CELLO_TOKEN", "from-env")
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		stop := startWorker(t, o, worker.Options{}, func(w *worker.Worker) { w.Handle("echo", echo) })
		waitFor(t, "registration", func() bool { return len(o.Registrations()) == 1 })
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if got := o.Requests()[0].Header.Get("Authorization"); got != "Bearer from-env" {
			t.Fatalf("Authorization = %q, want the token from CELLO_TOKEN", got)
		}
	})
}

func TestRotatedTokenFileIsPickedUp(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	write := func(s string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("token-one\n")
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		stop := startWorker(t, o, worker.Options{Credentials: cello.TokenFile(path)}, func(w *worker.Worker) { w.Handle("echo", echo) })
		waitFor(t, "a heartbeat", func() bool { return len(requests(o, http.MethodPost, "/heartbeat")) > 0 })
		write("token-two\n")
		seen := len(o.Requests())
		waitFor(t, "a request after the rotation", func() bool { return len(o.Requests()) > seen+1 })
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		first, last := o.Requests()[0], o.Requests()[seen+1]
		if first.Header.Get("Authorization") != "Bearer token-one" || last.Header.Get("Authorization") != "Bearer token-two" {
			t.Fatalf("first request sent %q and a later one %q, want the old then the rotated token",
				first.Header.Get("Authorization"), last.Header.Get("Authorization"))
		}
	})
}

func TestRegisterRefusedIsFatal(t *testing.T) {
	for _, tt := range []struct {
		status int
		want   error
	}{{http.StatusUnauthorized, cello.ErrUnauthorized}, {http.StatusForbidden, cello.ErrForbidden}} {
		t.Run(http.StatusText(tt.status), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				o := workertest.NewOrchestrator()
				o.FailNext(http.MethodPost, "/v1/workers", 5, tt.status)
				h := startHandle(t, o, worker.Options{Credentials: cello.StaticToken(testToken)}, func(w *worker.Worker) { w.Handle("echo", echo) })
				err := h.Wait()
				if !errors.Is(err, tt.want) {
					t.Fatalf("Run error = %v, want errors.Is %v", err, tt.want)
				}
				if got := len(requests(o, http.MethodPost, "/v1/workers")); got != 1 {
					t.Fatalf("register requests = %d, want exactly 1: credentials errors are not retried", got)
				}
				if strings.Contains(err.Error(), testToken) {
					t.Fatalf("error text contains the token: %v", err)
				}
			})
		})
	}
}

func TestHeartbeatRefusedEndsTheSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		o.FailNext(http.MethodPost, "/heartbeat", 1, http.StatusUnauthorized)
		var cause atomic.Value
		h := startHandle(t, o, worker.Options{Credentials: cello.StaticToken(testToken)}, func(w *worker.Worker) {
			w.Handle("block", func(ctx context.Context, _ worker.Task) (any, error) {
				<-ctx.Done()
				cause.Store(context.Cause(ctx))
				return nil, ctx.Err()
			})
		})
		o.Enqueue(workertest.Task{Name: "block"})
		err := h.Wait()
		if !errors.Is(err, cello.ErrUnauthorized) {
			t.Fatalf("Run error = %v, want errors.Is ErrUnauthorized", err)
		}
		if c, _ := cause.Load().(error); !errors.Is(c, cello.ErrUnauthorized) {
			t.Fatalf("handler context cause = %v, want the 401 error", c)
		}
		if got := len(o.Registrations()); got != 1 {
			t.Fatalf("registrations = %d, want 1: nothing registers again", got)
		}
		if order(o, http.MethodDelete, o.Registrations()[0].WorkerID) >= 0 {
			t.Fatal("worker tried to deregister with refused credentials")
		}
	})
}

func TestResultRefusedIsNotRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		o.FailNext(http.MethodPost, "/result", 1, http.StatusForbidden)
		var logs syncBuffer
		stop := startWorker(t, o, worker.Options{Capacity: 2, Credentials: cello.StaticToken(testToken), Logger: slog.New(slog.NewTextHandler(&logs, nil))},
			func(w *worker.Worker) { w.Handle("echo", echo) })
		o.Enqueue(workertest.Task{Name: "echo", Input: 1})
		waitFor(t, "the result request", func() bool { return len(requests(o, http.MethodPost, "/result")) > 0 })
		// Long enough for retries at 1 s, 3 s and 7 s, short of the 30 s after which the fake
		// treats the task of the refused result as a lost delivery and hands it out again.
		time.Sleep(10 * time.Second)
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if got := len(requests(o, http.MethodPost, "/result")); got != 1 {
			t.Fatalf("result requests = %d, want 1", got)
		}
		if !strings.Contains(logs.String(), "result dropped") {
			t.Fatalf("log = %s, want the dropped result logged", logs.String())
		}
		if strings.Contains(logs.String(), testToken) {
			t.Fatalf("log contains the token: %s", logs.String())
		}
	})
}

func TestTokenNeverAppearsInLogs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		o.FailNext(http.MethodPost, "/heartbeat", 1, http.StatusServiceUnavailable)
		o.FailNext(http.MethodPost, "/poll", 1, http.StatusBadGateway)
		var logs syncBuffer
		logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
		stop := startWorker(t, o, worker.Options{Credentials: cello.StaticToken(testToken), Logger: logger},
			func(w *worker.Worker) { w.Handle("echo", echo) })
		o.Enqueue(workertest.Task{Name: "echo", Input: 1})
		waitResults(t, o, 1)
		time.Sleep(5 * time.Second) // let the failing heartbeat and poll log their warnings
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if logs.Len() == 0 {
			t.Fatal("no log output captured")
		}
		if strings.Contains(logs.String(), testToken) {
			t.Fatalf("log contains the token:\n%s", logs.String())
		}
	})
}

func TestCredentialErrorSendsNoRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		path := filepath.Join(t.TempDir(), "missing")
		h := startHandle(t, o, worker.Options{Credentials: cello.TokenFile(path)}, func(w *worker.Worker) { w.Handle("echo", echo) })
		err := h.Wait()
		if err == nil || !strings.Contains(err.Error(), "token") {
			t.Fatalf("Run error = %v, want the token file error", err)
		}
		if got := len(o.Requests()); got != 0 {
			t.Fatalf("requests = %d, want none without a token", got)
		}
	})
}

func TestTokenThatCannotBeAHeaderIsNotRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		h := startHandle(t, o, worker.Options{Credentials: cello.StaticToken("line one\nline two")}, func(w *worker.Worker) { w.Handle("echo", echo) })
		err := h.Wait()
		if err == nil || errors.Is(err, cello.ErrUnavailable) || strings.Contains(err.Error(), "line one") {
			t.Fatalf("Run error = %v, want a plain error that does not show the token and is not retryable", err)
		}
		if got := len(o.Requests()); got != 0 {
			t.Fatalf("requests = %d, want none", got)
		}
	})
}

func TestNoCredentialsIgnoresTheEnvironment(t *testing.T) {
	t.Setenv(cello.TokenEnv, testToken)
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		stop := startWorker(t, o, worker.Options{Credentials: cello.NoCredentials{}}, func(w *worker.Worker) { w.Handle("echo", echo) })
		o.Enqueue(workertest.Task{Name: "echo", Input: 1})
		waitResults(t, o, 1)
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		reqs := o.Requests()
		if len(reqs) == 0 {
			t.Fatal("no requests")
		}
		for _, r := range reqs {
			if got := r.Header.Get("Authorization"); got != "" {
				t.Fatalf("%s %s sent Authorization %q, want none", r.Method, r.Path, got)
			}
		}
	})
}

func TestNameDefaultsToHOSTNAME(t *testing.T) {
	t.Setenv("HOSTNAME", "pod-7")
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		w, err := worker.New(worker.Options{BaseURL: o.URL(), HTTPClient: o.Client(), Logger: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		w.Handle("echo", echo)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- w.Run(ctx) }()
		waitFor(t, "registration", func() bool { return len(o.Registrations()) == 1 })
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if got := o.Registrations()[0].Name; got != "pod-7" {
			t.Fatalf("registered name = %q, want pod-7 from HOSTNAME", got)
		}
	})
}

func TestRegisterBackoffPacesRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator()
		o.FailNextRetryAfter(http.MethodPost, "/v1/workers", 3, http.StatusServiceUnavailable, -1)
		stop := startWorker(t, o, worker.Options{RegisterBackoff: worker.Backoff{Initial: 2 * time.Second, Max: 3 * time.Second}},
			func(w *worker.Worker) { w.Handle("echo", echo) })
		waitFor(t, "registration", func() bool { return len(o.Registrations()) == 1 })
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		got := gaps(requests(o, http.MethodPost, "/v1/workers"))
		want := []time.Duration{2 * time.Second, 3 * time.Second, 3 * time.Second}
		if len(got) != len(want) {
			t.Fatalf("registration gaps = %v, want %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("registration gaps = %v, want %v", got, want)
			}
		}
	})
}

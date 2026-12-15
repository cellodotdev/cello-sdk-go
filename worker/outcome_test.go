package worker_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cellodotdev/cello-sdk-go/worker"
	"github.com/cellodotdev/cello-sdk-go/worker/workertest"
)

// runOnce runs one task whose handler returns err and returns the result the orchestrator recorded.
func runOnce(t *testing.T, o *workertest.Orchestrator, opts worker.Options, err error) workertest.Result {
	t.Helper()
	var calls atomic.Int32
	stop := startWorker(t, o, opts, func(w *worker.Worker) {
		w.Handle("work", func(context.Context, worker.Task) (any, error) {
			if calls.Add(1) > 1 {
				return "again", nil // an uncounted retry is delivered again
			}
			return nil, err
		})
	})
	o.Enqueue(workertest.Task{Name: "work", MaxAttempts: 3})
	res := waitResults(t, o, 1)[0]
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	return res
}

func TestOutcomeMapping(t *testing.T) {
	tests := []struct {
		name  string
		err   error
		check func(t *testing.T, r workertest.Result)
	}{
		{"Retry", worker.Retry(30 * time.Second), func(t *testing.T, r workertest.Result) {
			if r.Status != "retry" || r.RetryAfterSeconds == nil || *r.RetryAfterSeconds != 30 || r.CountAttempt == nil || *r.CountAttempt || r.PauseStage {
				t.Fatalf("result = %+v, want retry after 30 s, uncounted, without a pause", r)
			}
		}},
		{"NonRetryable", worker.NonRetryable(errors.New("bad input")), func(t *testing.T, r workertest.Result) {
			if r.Status != "failed" || r.Error != "bad input" || !r.NonRetryable() {
				t.Fatalf("result = %+v, want failed with retryable false", r)
			}
		}},
		{"RateLimited", worker.RateLimited(10 * time.Second), func(t *testing.T, r workertest.Result) {
			if r.Status != "retry" || !r.PauseStage || r.RetryAfterSeconds == nil || *r.RetryAfterSeconds != 10 || r.CountAttempt == nil || *r.CountAttempt {
				t.Fatalf("result = %+v, want a stage pause with retry after 10 s, uncounted", r)
			}
		}},
		{"wrapped Retry", fmt.Errorf("provider: %w", worker.Retry(time.Second)), func(t *testing.T, r workertest.Result) {
			if r.Status != "retry" || r.Error != "provider: retry requested" {
				t.Fatalf("result = %+v, want a retry with message %q", r, "provider: retry requested")
			}
		}},
		{"counted retry", &worker.RetryError{Err: errors.New("flaky")}, func(t *testing.T, r workertest.Result) {
			if r.Status != "retry" || r.Error != "flaky" || r.CountAttempt != nil || r.RetryAfterSeconds != nil {
				t.Fatalf("result = %+v, want a counted retry without delay", r)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tt.check(t, runOnce(t, workertest.NewOrchestrator(), worker.Options{}, tt.err))
			})
		})
	}
}

func TestOutcomesDowngradeWithoutFeatures(t *testing.T) {
	tests := []struct {
		name     string
		o        func() *workertest.Orchestrator
		err      error
		wantWarn string
		check    func(t *testing.T, r workertest.Result)
	}{
		{"retry without negotiated features", func() *workertest.Orchestrator { return workertest.NewOrchestrator(workertest.WithFeatures()) },
			worker.Retry(time.Second), "feature=result-retry",
			func(t *testing.T, r workertest.Result) {
				if r.Status != "failed" || r.Retryable != nil || r.RetryAfterSeconds != nil {
					t.Fatalf("result = %+v, want a plain failure", r)
				}
			}},
		{"non-retryable on a 1.0 orchestrator", func() *workertest.Orchestrator {
			return workertest.NewOrchestrator(workertest.WithProtocolVersion("1.0"))
		},
			worker.NonRetryable(errors.New("bad")), "outcome=non_retryable",
			func(t *testing.T, r workertest.Result) {
				if r.Status != "failed" || r.Retryable != nil {
					t.Fatalf("result = %+v, want a failure without retryable", r)
				}
			}},
		{"pause without stage-pause", func() *workertest.Orchestrator {
			return workertest.NewOrchestrator(workertest.WithFeatures("result-retry"))
		}, worker.RateLimited(5 * time.Second), "feature=stage-pause",
			func(t *testing.T, r workertest.Result) {
				if r.Status != "retry" || r.PauseStage {
					t.Fatalf("result = %+v, want a retry without pauseStage", r)
				}
			}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var logs syncBuffer
				logger := slog.New(slog.NewTextHandler(&logs, nil))
				tt.check(t, runOnce(t, tt.o(), worker.Options{Logger: logger}, tt.err))
				if got := logs.String(); !strings.Contains(got, "outcome downgraded") || !strings.Contains(got, tt.wantWarn) {
					t.Fatalf("log = %s\nwant a warning %q with %q", got, "outcome downgraded", tt.wantWarn)
				}
			})
		})
	}
}

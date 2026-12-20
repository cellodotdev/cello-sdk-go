package worker

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

// SignalContext returns a context that ends when the process receives SIGTERM or SIGINT, the
// signals Kubernetes and a terminal send. Pass it to Run: the worker then drains and returns.
// The caller owns the process exit.
func SignalContext(parent context.Context) (context.Context, context.CancelFunc) {
	return signal.NotifyContext(parent, syscall.SIGTERM, os.Interrupt)
}

// ErrTaskFailed is what Run returns, wrapped with the task's error message, when a single-task
// worker ends because its task failed or asked for a retry.
var ErrTaskFailed = errors.New("worker: task failed")

// ErrTaskFailedFinal is what a single-task worker's Run returns, in addition to ErrTaskFailed,
// when its task failed with NonRetryable and the orchestrator was told so. It is not returned
// when the orchestrator lacks the result-retry feature: the failure is then reported as a plain
// one and the orchestrator may retry it.
var ErrTaskFailedFinal = errors.New("worker: task failed without retry")

// Exit codes of ExitCode, for a Kubernetes Job or any supervisor that reads the process status.
const (
	ExitOK         = 0 // Run returned nil: the single task succeeded, or the long-running worker shut down
	ExitTaskFailed = 1 // the single task failed or asked for a retry (ErrTaskFailed)
	ExitError      = 2 // anything else: invalid options or registration, a rejected registration, a lost session
	// ExitTaskFailedFinal is for a single task that failed without retry (ErrTaskFailedFinal). A Job
	// can map it to a pod failure policy that stops retrying, such as FailJob.
	ExitTaskFailedFinal = 3
)

// ExitCode maps the error of Run to a process exit status.
func ExitCode(err error) int {
	switch {
	case err == nil:
		return ExitOK
	case errors.Is(err, ErrTaskFailedFinal):
		return ExitTaskFailedFinal
	case errors.Is(err, ErrTaskFailed):
		return ExitTaskFailed
	default:
		return ExitError
	}
}

// Main is the whole main function of a worker: it builds a Worker from o, lets register bind the
// handlers, runs it until SIGTERM or SIGINT and returns the exit status for os.Exit. It logs a
// terminal error at error level as "worker stopped" and never calls os.Exit itself.
func Main(o Options, register func(w *Worker)) int {
	w, err := New(o)
	if err != nil {
		slog.Error("worker stopped", "error", err)
		return ExitCode(err)
	}
	register(w)
	ctx, stop := SignalContext(context.Background())
	defer stop()
	err = w.Run(ctx)
	if err != nil {
		w.o.Logger.Error("worker stopped", "error", err)
	}
	return ExitCode(err)
}

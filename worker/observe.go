package worker

import (
	"context"
	"time"
)

// Statuses a task can end with, as passed to Metrics.TaskFinished. The first three are the
// protocol's result statuses; StatusDropped means the worker reported nothing, or the
// orchestrator refused the result.
const (
	StatusSucceeded = "succeeded"
	StatusFailed    = "failed"
	StatusRetry     = "retry"
	StatusDropped   = "dropped"
)

// Metrics receives the lifecycle of every task. The runtime calls it from handler goroutines,
// so implementations must be safe for concurrent use. The cello-sdk-go/contrib/celloprom module
// implements it for Prometheus.
type Metrics interface {
	// TaskStarted is called when a task is received, before its handler runs.
	TaskStarted(taskName string)
	// TaskFinished is called once per task that TaskStarted announced, with the status that was
	// reported, or StatusDropped, and the time since the task was received.
	TaskFinished(taskName, status string, duration time.Duration)
}

// Interceptor wraps a handler: it runs around the registered handler and may change the
// context, the task or the result. The first interceptor of Options.Interceptors is the
// outermost. Call next to continue the chain. The cellootel module provides a tracing one.
type Interceptor func(ctx context.Context, t Task, next Handler) (any, error)

// noopMetrics is the default Metrics.
type noopMetrics struct{}

func (noopMetrics) TaskStarted(string)                         {}
func (noopMetrics) TaskFinished(string, string, time.Duration) {}

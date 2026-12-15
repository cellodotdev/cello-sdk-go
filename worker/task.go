package worker

import (
	"context"
	"encoding/json"
	"time"
)

// Task is one assignment received from the orchestrator. A task whose input is stored by
// reference has InputRef set; the runtime fetches the input before the handler runs, so
// handlers always see Input.
type Task struct {
	ID          string          `json:"id"`
	Name        string          `json:"name"`
	Attempt     int             `json:"attempt"`     // counted deliveries so far, 1-based
	MaxAttempts int             `json:"maxAttempts"` // the stage's retry.maxAttempts; 1 without a retry policy
	Priority    int             `json:"priority"`
	Input       json.RawMessage `json:"input"`
	InputRef    string          `json:"inputRef,omitempty"`
	Deadline    time.Time       `json:"deadline,omitzero"` // when this delivery times out; zero: no timeout

	// W3C trace context of this delivery; empty for tasks without a trace. The runtime only
	// exposes the values; the cellootel module continues the trace from them.
	Traceparent string `json:"traceparent,omitempty"`
	Tracestate  string `json:"tracestate,omitempty"`

	// Origin fields, set for tasks of a pipeline run. Indexes start at 0.
	RunID      string `json:"runId,omitempty"` // empty for tasks queued through POST /v1/tasks
	Namespace  string `json:"namespace,omitempty"`
	Pipeline   string `json:"pipeline,omitempty"`
	Stage      string `json:"stage,omitempty"`
	StageIndex int    `json:"stageIndex,omitempty"`
	BatchIndex int    `json:"batchIndex,omitempty"`
	BatchCount int    `json:"batchCount,omitempty"` // number of tasks of the stage

	WorkerID string `json:"-"` // the registration that received the task
}

type taskKey struct{}

// TaskFromContext returns the task a handler context belongs to.
func TaskFromContext(ctx context.Context) (Task, bool) {
	t, ok := ctx.Value(taskKey{}).(Task)
	return t, ok
}

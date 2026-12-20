package workertest

import (
	"encoding/json"
	"fmt"
	"time"
)

// Task is a task to queue. Zero fields get defaults: a generated id, Attempt 1 is what a first
// delivery reports, and MaxAttempts 1.
type Task struct {
	ID, Name    string
	Input       any // JSON-encoded; a json.RawMessage is used as is
	Attempt     int
	MaxAttempts int
	Priority    int // sent as the assigned task's priority
	// InputByReference hands the input out as inputRef even when it is small. It needs
	// WithPayloadLimits with a maxPayload above 0.
	InputByReference bool
	Deadline         time.Time
	RunID            string // when set, the task is a pipeline task and carries the origin fields
	Namespace        string
	Pipeline         string

	StageIndex, BatchIndex, BatchCount int
	Traceparent, Tracestate            string
}

// Result is a result the orchestrator accepted.
type Result struct {
	WorkerID, TaskID, TaskName string
	Status                     string
	Output                     json.RawMessage
	OutputRef, Error           string
	Retryable                  *bool
	RetryAfterSeconds          *int
	CountAttempt               *bool
	PauseStage                 bool
}

// Succeeded reports status "succeeded".
func (r Result) Succeeded() bool { return r.Status == "succeeded" }

// NonRetryable reports a failed result that ended the task whatever the stage's retry policy.
func (r Result) NonRetryable() bool {
	return r.Status == "failed" && r.Retryable != nil && !*r.Retryable
}

// DecodeOutput decodes the output of a succeeded result into v.
func (r Result) DecodeOutput(v any) error {
	if !r.Succeeded() {
		return fmt.Errorf("workertest: result is %s, not succeeded", r.Status)
	}
	if err := json.Unmarshal(r.Output, v); err != nil {
		return fmt.Errorf("workertest: decode output: %w", err)
	}
	return nil
}

// RetryRequested reports a result of status retry.
func (r Result) RetryRequested() bool { return r.Status == "retry" }

// RateLimited reports a retry result that also paused the stage, which is how a handler reports
// a rate limit.
func (r Result) RateLimited() bool { return r.RetryRequested() && r.PauseStage }

// assignedTask is the AssignedTask object of a poll response.
type assignedTask struct {
	ID          string          `json:"id"`
	Name        string          `json:"name"`
	Input       json.RawMessage `json:"input"`
	InputRef    string          `json:"inputRef,omitempty"`
	Attempt     int             `json:"attempt"`
	MaxAttempts int             `json:"maxAttempts"`
	Priority    int             `json:"priority"`
	Deadline    *time.Time      `json:"deadline,omitempty"`
	Traceparent string          `json:"traceparent,omitempty"`
	Tracestate  string          `json:"tracestate,omitempty"`
	RunID       string          `json:"runId,omitempty"`
	Namespace   string          `json:"namespace,omitempty"`
	Pipeline    string          `json:"pipeline,omitempty"`
	Stage       string          `json:"stage,omitempty"`
	StageIndex  *int            `json:"stageIndex,omitempty"`
	BatchIndex  *int            `json:"batchIndex,omitempty"`
	BatchCount  *int            `json:"batchCount,omitempty"`
}

func (t *taskState) assigned() assignedTask {
	a := assignedTask{
		ID: t.ID, Name: t.Name, Input: t.input, Attempt: t.attempt, MaxAttempts: t.MaxAttempts, Priority: t.Priority,
		Traceparent: t.Traceparent, Tracestate: t.Tracestate,
	}
	if t.inputRef {
		a.Input, a.InputRef = json.RawMessage("null"), "tasks/"+t.ID+"/input"
	}
	if !t.Deadline.IsZero() {
		d := t.Deadline
		a.Deadline = &d
	}
	if t.RunID != "" {
		a.RunID, a.Namespace, a.Pipeline, a.Stage = t.RunID, t.Namespace, t.Pipeline, t.Name
		a.StageIndex, a.BatchIndex, a.BatchCount = &t.StageIndex, &t.BatchIndex, &t.BatchCount
	}
	return a
}

// Enqueue queues a task and returns its id. It panics when Input cannot be encoded as JSON.
func (o *Orchestrator) Enqueue(t Task) string {
	input, ok := t.Input.(json.RawMessage)
	if !ok {
		var err error
		if input, err = json.Marshal(t.Input); err != nil {
			panic(fmt.Sprintf("workertest: encode input of task %q: %v", t.Name, err))
		}
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if t.InputByReference && o.cfg.maxPayload == 0 {
		panic(fmt.Sprintf("workertest: task %q: InputByReference needs WithPayloadLimits with maxPayload above 0", t.Name))
	}
	if t.ID == "" {
		t.ID = o.nextID()
	}
	if t.MaxAttempts == 0 {
		t.MaxAttempts = 1
	}
	ts := &taskState{
		Task: t, state: stateQueued, input: input, seq: len(o.order),
		// attempt counts assignments; Attempt 3 given by the caller means the third delivery.
		attempt:  max(t.Attempt-1, 0),
		inputRef: t.InputByReference || (o.cfg.maxPayload > 0 && int64(len(input)) > o.cfg.maxInline),
	}
	if !t.Deadline.IsZero() {
		ts.timeout = time.Until(t.Deadline)
	}
	o.tasks[t.ID] = ts
	o.order = append(o.order, ts)
	o.notify()
	return t.ID
}

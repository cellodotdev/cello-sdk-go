package client

import "time"

// RunState is the state of a run. A run is running until it finishes.
type RunState string

// States of a run.
const (
	RunRunning   RunState = "running"
	RunSucceeded RunState = "succeeded"
	RunFailed    RunState = "failed"
	RunCancelled RunState = "cancelled"
)

// Run is one execution of a pipeline, as trigger, cancel and the run list return it.
type Run struct {
	ID          string    `json:"id"`
	Namespace   string    `json:"namespace"`
	Pipeline    string    `json:"pipeline"`
	State       RunState  `json:"state"`
	Stage       string    `json:"stage"`
	StageIndex  int       `json:"stageIndex"`
	StageCount  int       `json:"stageCount"`
	Error       string    `json:"error,omitempty"`
	FailedTasks int       `json:"failedTasks"`
	Priority    int       `json:"priority"`
	ScheduledAt time.Time `json:"scheduledAt,omitzero"`
	StartedAt   time.Time `json:"startedAt"`
	FinishedAt  time.Time `json:"finishedAt,omitzero"`
}

// RunDetail is a run with its stages, as GET /v1/runs/{runId} returns it.
type RunDetail struct {
	Run
	Stages []RunStage `json:"stages"`
}

// RunStage is one stage of a run and the number of its tasks in each state.
type RunStage struct {
	Index int        `json:"index"`
	Name  string     `json:"name"`
	Total int        `json:"total"`
	Tasks TaskCounts `json:"tasks"`
}

// TaskCounts is the number of tasks of a stage in each state.
type TaskCounts struct {
	Queued    int `json:"queued"`
	Assigned  int `json:"assigned"`
	Succeeded int `json:"succeeded"`
	Failed    int `json:"failed"`
	Cancelled int `json:"cancelled"`
}

// Pipeline is a pipeline as the orchestrator recorded it from its Pipeline resource.
type Pipeline struct {
	Namespace  string    `json:"namespace"`
	Name       string    `json:"name"`
	Generation int64     `json:"generation"`
	StageCount int       `json:"stageCount"`
	ObservedAt time.Time `json:"observedAt"`
}

// pipelineList is the body of GET /v1/pipelines.
type pipelineList struct {
	Pipelines []Pipeline `json:"pipelines"`
}

// RunPage is one page of runs. NextCursor is empty on the last page.
type RunPage struct {
	Runs       []Run  `json:"runs"`
	NextCursor string `json:"nextCursor,omitempty"`
}

// TriggerOptions are the input and keys of a new run.
type TriggerOptions struct {
	Input          any    // JSON-encoded and delivered to the first stage; nil sends no input
	Priority       int    // -100..100; zero is omitted and means the default priority
	IdempotencyKey string // header Idempotency-Key: a repeat returns the run it started
	ConcurrencyKey string // header Concurrency-Key: a trigger while a run with this key runs returns that run
	Traceparent    string // header traceparent, W3C trace context of the caller
	Tracestate     string // header tracestate, kept with the run when traceparent is valid
}

// WaitOptions configures WaitRun.
type WaitOptions struct {
	Interval time.Duration // between polls; zero: 2s
}

// ListRunsOptions filters a page of runs. Filters combine with AND; zero values are not sent.
type ListRunsOptions struct {
	Namespace     string
	Pipeline      string
	State         RunState
	StartedAfter  time.Time // runs that started at or after this time
	StartedBefore time.Time // runs that started before this time
	Limit         int       // runs per page, 1..200; zero: the orchestrator's 50
	Cursor        string    // NextCursor of the previous page, with the same filters
}

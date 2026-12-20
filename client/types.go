package client

import (
	"encoding/json"
	"time"
)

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

// TaskState is the state of a task. Values the SDK does not know decode as they are.
type TaskState string

// States of a task.
const (
	TaskQueued    TaskState = "queued"
	TaskAssigned  TaskState = "assigned"
	TaskSucceeded TaskState = "succeeded"
	TaskFailed    TaskState = "failed"
	TaskCancelled TaskState = "cancelled"
)

// RunEventType is the type of a run event. Values the SDK does not know decode as they are.
type RunEventType string

// Types of run events.
const (
	EventRunStarted   RunEventType = "run_started"
	EventStageQueued  RunEventType = "stage_queued"
	EventTaskAssigned RunEventType = "task_assigned"
	EventTaskReleased RunEventType = "task_released"
	EventTaskRetried  RunEventType = "task_retried"
	EventTaskFailed   RunEventType = "task_failed"
	EventRunFinished  RunEventType = "run_finished"
	EventRunRetried   RunEventType = "run_retried"
)

// PipelineDetail is a pipeline with its stages, schedule and newest runs, as GET
// /v1/pipelines/{namespace}/{name} returns it.
type PipelineDetail struct {
	Pipeline
	Schedule   string          `json:"schedule,omitempty"` // cron expression in UTC; empty for a pipeline that only runs on request
	NextRunAt  time.Time       `json:"nextRunAt,omitzero"` // zero without a valid schedule and while suspended
	Suspended  bool            `json:"suspended"`          // spec.suspend: no run starts, not even on request
	Accepted   Acceptance      `json:"accepted"`           // the Accepted condition of the last reconcile
	Stages     []PipelineStage `json:"stages"`
	RecentRuns []Run           `json:"recentRuns"` // newest first, at most 10
}

// Acceptance is the Accepted condition of a Pipeline resource as the orchestrator last reported it.
type Acceptance struct {
	Status  string `json:"status"` // "True", "False" or "Unknown"
	Reason  string `json:"reason"` // Recorded, InvalidSchedule or NotReconciled
	Message string `json:"message"`
}

// PipelineStage is one stage of a pipeline as the orchestrator recorded it.
type PipelineStage struct {
	Name    string   `json:"name"`
	Image   string   `json:"image"`
	Command []string `json:"command,omitempty"`
	FanOut  string   `json:"fanOut,omitempty"` // PerItem or PerAvailableWorker; empty without fan-out
}

// Queue is the open work of one task name and the workers that serve it.
type Queue struct {
	TaskName string `json:"taskName"`
	Queued   int    `json:"queued"`
	Assigned int    `json:"assigned"`
	// OldestQueuedAgeSeconds is the age of the oldest queued task that is claimable now; 0 when none is.
	OldestQueuedAgeSeconds float64 `json:"oldestQueuedAgeSeconds"`
	Workers                int     `json:"workers"`  // registered workers that serve the task name
	Capacity               int     `json:"capacity"` // the sum of their capacity
}

// queueList is the body of GET /v1/queues.
type queueList struct {
	Queues []Queue `json:"queues"`
}

// RunEvent is one entry of a run's history.
type RunEvent struct {
	Seq    int64          `json:"seq"` // orders the events of a run
	Type   RunEventType   `json:"type"`
	At     time.Time      `json:"at"`
	Detail map[string]any `json:"detail"` // by type; see the OpenAPI document
}

// RunEventPage is one page of run events. NextAfter is the Seq to pass as After for the next page;
// it is 0 on the last page, as sequence numbers start at 1.
type RunEventPage struct {
	Events    []RunEvent `json:"events"`
	NextAfter int64      `json:"nextAfter,omitempty"`
}

// RunTask is a task of a run, without its input and output.
type RunTask struct {
	ID         string     `json:"id"`
	Name       string     `json:"name"` // equals the stage name
	StageIndex int        `json:"stageIndex"`
	BatchIndex int        `json:"batchIndex"` // position among the tasks of the stage
	State      TaskState  `json:"state"`
	Attempt    int        `json:"attempt"` // counted deliveries so far
	WorkerID   string     `json:"workerId,omitempty"`
	AssignedAt time.Time  `json:"assignedAt,omitzero"`
	FinishedAt time.Time  `json:"finishedAt,omitzero"`
	Error      *TaskError `json:"error,omitempty"`
}

// TaskError is the error a worker reported for a task.
type TaskError struct {
	Message string `json:"message"` // at most 4096 bytes
}

// RunTaskPage is one page of the tasks of a run. NextCursor is empty on the last page.
type RunTaskPage struct {
	Tasks      []RunTask `json:"tasks"`
	NextCursor string    `json:"nextCursor,omitempty"`
}

// AuditRecord is one mutating API call, as the orchestrator recorded it.
type AuditRecord struct {
	ID            int64     `json:"id"` // increases with every record
	At            time.Time `json:"at"`
	Principal     string    `json:"principal"` // the caller's Kubernetes username
	Method        string    `json:"method"`
	Route         string    `json:"route"`  // the route's path pattern
	Status        int       `json:"status"` // the HTTP status the call was answered with
	Namespace     string    `json:"namespace,omitempty"`
	Pipeline      string    `json:"pipeline,omitempty"`
	RunID         string    `json:"runId,omitempty"`
	WorkerID      string    `json:"workerId,omitempty"`
	SourceAddress string    `json:"sourceAddress"`
}

// AuditRecordPage is one page of audit records, newest first. NextCursor is empty on the last page.
type AuditRecordPage struct {
	Records    []AuditRecord `json:"records"`
	NextCursor string        `json:"nextCursor,omitempty"`
}

// Task is a task as GET /v1/tasks/{taskId} and POST /v1/tasks return it. The origin fields (RunID
// and the ones after it) are empty for a bare task.
type Task struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	State       TaskState `json:"state"`
	Attempt     int       `json:"attempt"`
	MaxAttempts int       `json:"maxAttempts"`
	Priority    int       `json:"priority"`
	// Input and Output are only present for payload readers (ADR-0016); they are nil when the
	// answer lacks them. InputRef and OutputRef say the payload is stored by reference, in which
	// case the answer carries null.
	Input      json.RawMessage `json:"input,omitempty"`
	InputRef   string          `json:"inputRef,omitempty"`
	Output     json.RawMessage `json:"output,omitempty"`
	OutputRef  string          `json:"outputRef,omitempty"`
	Error      *TaskError      `json:"error,omitempty"`
	WorkerID   string          `json:"workerId,omitempty"`
	CreatedAt  time.Time       `json:"createdAt"`
	AssignedAt time.Time       `json:"assignedAt,omitzero"`
	FinishedAt time.Time       `json:"finishedAt,omitzero"`
	Deadline   time.Time       `json:"deadline,omitzero"` // while assigned, when the stage has a timeout

	RunID      string `json:"runId,omitempty"`
	Namespace  string `json:"namespace,omitempty"`
	Pipeline   string `json:"pipeline,omitempty"`
	Stage      string `json:"stage,omitempty"`
	StageIndex int    `json:"stageIndex,omitempty"`
	BatchIndex int    `json:"batchIndex,omitempty"`
	BatchCount int    `json:"batchCount,omitempty"`
}

// Worker is a registered worker, as GET /v1/workers returns it.
type Worker struct {
	ID              string       `json:"id"`
	Name            string       `json:"name"`
	Tasks           []string     `json:"tasks"`
	Capacity        int          `json:"capacity"`
	ActiveTasks     int          `json:"activeTasks"`
	Draining        bool         `json:"draining"`
	Available       bool         `json:"available"` // not draining and ActiveTasks below Capacity
	Scope           *WorkerScope `json:"scope,omitempty"`
	ProtocolVersion string       `json:"protocolVersion"` // negotiated at registration
	Lifecycle       string       `json:"lifecycle"`       // long-running or single-task
	RegisteredAt    time.Time    `json:"registeredAt"`
	LastSeenAt      time.Time    `json:"lastSeenAt"`
}

// WorkerScope is the pipeline a worker was registered for.
type WorkerScope struct {
	Namespace string `json:"namespace"`
	Pipeline  string `json:"pipeline"`
}

// workerList is the body of GET /v1/workers.
type workerList struct {
	Workers []Worker `json:"workers"`
}

// enqueueBody is the body of POST /v1/tasks; an absent input is stored as null.
type enqueueBody struct {
	Name  string `json:"name"`
	Input any    `json:"input,omitempty"`
}

// ListRunEventsOptions pages the events of a run.
type ListRunEventsOptions struct {
	After int64 // only events with a greater Seq: the NextAfter of the previous page; zero: from the start
	Limit int   // events per page, 1..500; zero: the orchestrator's 100
}

// ListRunTasksOptions filters a page of the tasks of a run.
type ListRunTasksOptions struct {
	StageIndex *int      // only tasks of this stage; nil: every stage
	State      TaskState // only tasks in this state
	Limit      int       // tasks per page, 1..500; zero: the orchestrator's 100
	Cursor     string    // NextCursor of the previous page, with the same filters
}

// ListAuditRecordsOptions filters a page of audit records.
type ListAuditRecordsOptions struct {
	Namespace string // only records of this namespace
	Limit     int    // records per page, 1..200; zero: the orchestrator's 50
	Cursor    string // NextCursor of the previous page, with the same filters
}

// ListWorkersOptions filters the registered workers. Filters combine with AND.
type ListWorkersOptions struct {
	Namespace string // only workers scoped to this namespace
	TaskName  string // only workers that serve this task name
	Lifecycle string // long-running or single-task
	Available *bool  // true: not draining and with free capacity; false: the others; nil: all
}

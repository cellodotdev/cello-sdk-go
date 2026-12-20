package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"time"

	cello "github.com/cellodotdev/cello-sdk-go"
	"github.com/cellodotdev/cello-sdk-go/internal/httpapi"
)

// Defaults of Options and WaitOptions; the zero value of each field selects them.
const (
	defaultTimeout  = 10 * time.Second
	defaultInterval = 2 * time.Second
)

// Options configures a Client. The zero value is usable when CELLO_ORCHESTRATOR_URL is set.
type Options struct {
	BaseURL    string        // empty: CELLO_ORCHESTRATOR_URL
	HTTPClient *http.Client  // nil: &http.Client{}
	Timeout    time.Duration // per call; zero: 10s; negative: no limit beyond the context
	// Credentials supplies the bearer token sent with every call. Nil: cello.CredentialsFromEnv,
	// which reads CELLO_TOKEN_FILE or CELLO_TOKEN and sends nothing when neither is set.
	// cello.NoCredentials{} sends nothing whatever the environment says.
	Credentials cello.CredentialSource
}

// Client calls the orchestrator API. It is safe for concurrent use.
type Client struct {
	api     *httpapi.Client
	timeout time.Duration
}

// New resolves the options and returns a Client.
func New(o Options) (*Client, error) {
	base := o.BaseURL
	if base == "" {
		base = os.Getenv("CELLO_ORCHESTRATOR_URL")
	}
	if base == "" {
		return nil, errors.New("client: CELLO_ORCHESTRATOR_URL is not set")
	}
	base, err := httpapi.ParseBaseURL(base)
	if err != nil {
		return nil, fmt.Errorf("client: orchestrator URL: %w", err)
	}
	if o.HTTPClient == nil {
		o.HTTPClient = &http.Client{}
	}
	if o.Timeout == 0 {
		o.Timeout = defaultTimeout
	}
	creds, err := httpapi.ResolveCredentials(o.Credentials)
	if err != nil {
		return nil, fmt.Errorf("client: credentials: %w", err)
	}
	o.Credentials = creds
	return &Client{api: &httpapi.Client{BaseURL: base, HTTP: o.HTTPClient, Credentials: o.Credentials}, timeout: o.Timeout}, nil
}

// TriggerRun starts a run of the pipeline namespace/pipeline and returns it in state running.
// created is false when an Idempotency-Key or Concurrency-Key matched a run that already exists;
// that run is returned instead of a new one.
func (c *Client) TriggerRun(ctx context.Context, namespace, pipeline string, o TriggerOptions) (run Run, created bool, err error) {
	if name, ok := o.invalidHeader(); !ok {
		// The value is not in the message: an idempotency key can be a secret-derived string.
		return Run{}, false, fmt.Errorf("client: trigger run: %s is not a valid header value", name)
	}
	body, err := json.Marshal(triggerBody{Input: o.Input, Priority: o.Priority})
	if err != nil {
		return Run{}, false, fmt.Errorf("client: trigger run: encode request: %w", err)
	}
	status, err := c.api.Do(ctx, httpapi.Request{
		Method:      opTriggerRun.method,
		Path:        opTriggerRun.expand(namespace, pipeline),
		Timeout:     c.timeout,
		Header:      o.header(),
		Body:        body,
		ContentType: "application/json",
	}, httpapi.DecodeInto(&run))
	if err != nil {
		return Run{}, false, fmt.Errorf("client: trigger run: %w", err)
	}
	return run, status == http.StatusCreated, nil
}

// GetRun reads a run with its stages.
func (c *Client) GetRun(ctx context.Context, runID string) (RunDetail, error) {
	var run RunDetail
	if err := c.call(ctx, opGetRun, opGetRun.expand(runID), nil, &run); err != nil {
		return RunDetail{}, fmt.Errorf("client: get run: %w", err)
	}
	return run, nil
}

// WaitRun polls GetRun until the run leaves state running and returns it. A poll that finds the
// orchestrator unavailable is retried at the next tick, or later when the orchestrator asked for it
// with Retry-After; any other error ends the wait. When ctx
// ends first, WaitRun returns the last run it read and the context's error.
func (c *Client) WaitRun(ctx context.Context, runID string, o WaitOptions) (RunDetail, error) {
	interval := o.Interval
	if interval == 0 {
		interval = defaultInterval
	}
	var last RunDetail
	for {
		wait := interval
		run, err := c.GetRun(ctx, runID)
		switch {
		case err == nil && run.State != RunRunning:
			return run, nil
		case err == nil:
			last = run
		case !errors.Is(err, cello.ErrUnavailable):
			return last, err
		default:
			var ce *cello.Error
			if errors.As(err, &ce) {
				wait = max(interval, ce.RetryAfter)
			}
		}
		select {
		case <-ctx.Done():
			return last, fmt.Errorf("client: wait run: %w", ctx.Err())
		case <-time.After(wait):
		}
	}
}

// CancelRun ends a running run as cancelled. Cancelling a run that already finished returns it
// unchanged, so retrying a cancel is safe.
func (c *Client) CancelRun(ctx context.Context, runID string) (Run, error) {
	var run Run
	if err := c.call(ctx, opCancelRun, opCancelRun.expand(runID), nil, &run); err != nil {
		return Run{}, fmt.Errorf("client: cancel run: %w", err)
	}
	return run, nil
}

// ListRuns returns one page of runs, newest first. Follow RunPage.NextCursor to read the rest.
func (c *Client) ListRuns(ctx context.Context, o ListRunsOptions) (RunPage, error) {
	var page RunPage
	if err := c.call(ctx, opListRuns, opListRuns.path+o.query(), nil, &page); err != nil {
		return RunPage{}, fmt.Errorf("client: list runs: %w", err)
	}
	return page, nil
}

// ListPipelines returns the pipelines of namespace, or of every namespace when namespace is empty.
func (c *Client) ListPipelines(ctx context.Context, namespace string) ([]Pipeline, error) {
	var list pipelineList
	if err := c.call(ctx, opListPipelines, opListPipelines.path+namespaceQuery(namespace), nil, &list); err != nil {
		return nil, fmt.Errorf("client: list pipelines: %w", err)
	}
	return list.Pipelines, nil
}

// triggerBody leaves out what is unset: absent input is null and absent priority is 0 on the
// orchestrator, so omitting them sends exactly what the caller set.
type triggerBody struct {
	Input    any `json:"input,omitempty"`
	Priority int `json:"priority,omitempty"`
}

// call sends one request of op to path, which carries the query, and decodes a 2xx body into out.
func (c *Client) call(ctx context.Context, op operation, path string, in, out any) error {
	return c.api.JSON(ctx, op.method, path, c.timeout, in, out)
}

// namespaceQuery is the query of the operations that filter by namespace alone.
func namespaceQuery(namespace string) string {
	if namespace == "" {
		return ""
	}
	return "?" + url.Values{"namespace": {namespace}}.Encode()
}

// header carries the idempotency and concurrency keys and the trace context as headers.
func (o TriggerOptions) header() http.Header {
	h := http.Header{}
	if o.IdempotencyKey != "" {
		h.Set("Idempotency-Key", o.IdempotencyKey)
	}
	if o.ConcurrencyKey != "" {
		h.Set("Concurrency-Key", o.ConcurrencyKey)
	}
	if o.Traceparent != "" {
		h.Set("traceparent", o.Traceparent)
	}
	if o.Tracestate != "" {
		h.Set("tracestate", o.Tracestate)
	}
	return h
}

// invalidHeader names the first header that cannot carry its value, or reports ok.
func (o TriggerOptions) invalidHeader() (name string, ok bool) {
	for _, h := range []struct{ name, value string }{
		{"Idempotency-Key", o.IdempotencyKey},
		{"Concurrency-Key", o.ConcurrencyKey},
		{"traceparent", o.Traceparent},
		{"tracestate", o.Tracestate},
	} {
		if !httpapi.ValidHeaderValue(h.value) {
			return h.name, false
		}
	}
	return "", true
}

// query encodes the filters. Limit is sent whenever it is set, so an out-of-range value reaches
// the orchestrator and is rejected there instead of being dropped here.
func (o ListRunsOptions) query() string {
	q := url.Values{}
	if o.Namespace != "" {
		q.Set("namespace", o.Namespace)
	}
	if o.Pipeline != "" {
		q.Set("pipeline", o.Pipeline)
	}
	if o.State != "" {
		q.Set("state", string(o.State))
	}
	// RFC 3339 with full precision: a truncated bound would widen the filter.
	if !o.StartedAfter.IsZero() {
		q.Set("startedAfter", o.StartedAfter.Format(time.RFC3339Nano))
	}
	if !o.StartedBefore.IsZero() {
		q.Set("startedBefore", o.StartedBefore.Format(time.RFC3339Nano))
	}
	if o.Limit != 0 {
		q.Set("limit", strconv.Itoa(o.Limit))
	}
	if o.Cursor != "" {
		q.Set("cursor", o.Cursor)
	}
	return encodeQuery(q)
}

// GetPipeline reads a pipeline with its stages, schedule, next scheduled run and newest runs.
func (c *Client) GetPipeline(ctx context.Context, namespace, name string) (PipelineDetail, error) {
	var detail PipelineDetail
	if err := c.call(ctx, opGetPipeline, opGetPipeline.expand(namespace, name), nil, &detail); err != nil {
		return PipelineDetail{}, fmt.Errorf("client: get pipeline: %w", err)
	}
	return detail, nil
}

// ListQueues returns the open work and the workers of every task name, ordered by name. The
// counts cover the caller's namespace; namespace narrows them, and empty reads them all.
func (c *Client) ListQueues(ctx context.Context, namespace string) ([]Queue, error) {
	var list queueList
	if err := c.call(ctx, opListQueues, opListQueues.path+namespaceQuery(namespace), nil, &list); err != nil {
		return nil, fmt.Errorf("client: list queues: %w", err)
	}
	return list.Queues, nil
}

// ListRunEvents returns one page of a run's history in Seq order. Follow RunEventPage.NextAfter
// as ListRunEventsOptions.After to read the rest.
func (c *Client) ListRunEvents(ctx context.Context, runID string, o ListRunEventsOptions) (RunEventPage, error) {
	var page RunEventPage
	if err := c.call(ctx, opListRunEvents, opListRunEvents.expand(runID)+o.query(), nil, &page); err != nil {
		return RunEventPage{}, fmt.Errorf("client: list run events: %w", err)
	}
	return page, nil
}

// ListRunTasks returns one page of the tasks of a run in stage and batch order, without their
// inputs and outputs. Follow RunTaskPage.NextCursor to read the rest.
func (c *Client) ListRunTasks(ctx context.Context, runID string, o ListRunTasksOptions) (RunTaskPage, error) {
	var page RunTaskPage
	if err := c.call(ctx, opListRunTasks, opListRunTasks.expand(runID)+o.query(), nil, &page); err != nil {
		return RunTaskPage{}, fmt.Errorf("client: list run tasks: %w", err)
	}
	return page, nil
}

// RetryRun turns a failed run back into running from the stage that failed and returns it. A run
// that has not failed is a 409 (cello.ErrConflict).
func (c *Client) RetryRun(ctx context.Context, runID string) (Run, error) {
	var run Run
	if err := c.call(ctx, opRetryRun, opRetryRun.expand(runID), nil, &run); err != nil {
		return Run{}, fmt.Errorf("client: retry run: %w", err)
	}
	return run, nil
}

// ListAuditRecords returns one page of the audit records of mutating API calls, newest first.
// Follow AuditRecordPage.NextCursor to read the rest.
func (c *Client) ListAuditRecords(ctx context.Context, o ListAuditRecordsOptions) (AuditRecordPage, error) {
	var page AuditRecordPage
	if err := c.call(ctx, opListAuditRecords, opListAuditRecords.path+o.query(), nil, &page); err != nil {
		return AuditRecordPage{}, fmt.Errorf("client: list audit records: %w", err)
	}
	return page, nil
}

// EnqueueTask queues a task that belongs to no run, with input encoded as JSON (nil sends none).
// It is for development only: the orchestrator answers 404 unless it runs with DEV_BARE_TASKS=true,
// and only a cluster-wide caller may queue one. Pipeline runs are the supported way to queue work.
func (c *Client) EnqueueTask(ctx context.Context, name string, input any) (Task, error) {
	var task Task
	if err := c.call(ctx, opEnqueueTask, opEnqueueTask.path, enqueueBody{Name: name, Input: input}, &task); err != nil {
		return Task{}, fmt.Errorf("client: enqueue task: %w", err)
	}
	return task, nil
}

// GetTask reads a task with its state and, once it ended, its error. Input and Output come only
// with a caller that may read payloads (ADR-0016) and are nil otherwise.
func (c *Client) GetTask(ctx context.Context, taskID string) (Task, error) {
	var task Task
	if err := c.call(ctx, opGetTask, opGetTask.expand(taskID), nil, &task); err != nil {
		return Task{}, fmt.Errorf("client: get task: %w", err)
	}
	return task, nil
}

// ListWorkers returns the registered workers, oldest registration first. The list holds the
// workers scoped to the caller's namespace; a cluster-wide caller sees every worker.
func (c *Client) ListWorkers(ctx context.Context, o ListWorkersOptions) ([]Worker, error) {
	var list workerList
	if err := c.call(ctx, opListWorkers, opListWorkers.path+o.query(), nil, &list); err != nil {
		return nil, fmt.Errorf("client: list workers: %w", err)
	}
	return list.Workers, nil
}

// query encodes the position of the page. Zero values are not sent.
func (o ListRunEventsOptions) query() string {
	q := url.Values{}
	if o.After != 0 {
		q.Set("after", strconv.FormatInt(o.After, 10))
	}
	if o.Limit != 0 {
		q.Set("limit", strconv.Itoa(o.Limit))
	}
	return encodeQuery(q)
}

// query encodes the filters. StageIndex 0 is sent, as it names the first stage.
func (o ListRunTasksOptions) query() string {
	q := url.Values{}
	if o.StageIndex != nil {
		q.Set("stageIndex", strconv.Itoa(*o.StageIndex))
	}
	if o.State != "" {
		q.Set("state", string(o.State))
	}
	if o.Limit != 0 {
		q.Set("limit", strconv.Itoa(o.Limit))
	}
	if o.Cursor != "" {
		q.Set("cursor", o.Cursor)
	}
	return encodeQuery(q)
}

func (o ListAuditRecordsOptions) query() string {
	q := url.Values{}
	if o.Namespace != "" {
		q.Set("namespace", o.Namespace)
	}
	if o.Limit != 0 {
		q.Set("limit", strconv.Itoa(o.Limit))
	}
	if o.Cursor != "" {
		q.Set("cursor", o.Cursor)
	}
	return encodeQuery(q)
}

// query encodes the filters. Available false is sent: it selects the workers that are not available.
func (o ListWorkersOptions) query() string {
	q := url.Values{}
	if o.Namespace != "" {
		q.Set("namespace", o.Namespace)
	}
	if o.TaskName != "" {
		q.Set("taskName", o.TaskName)
	}
	if o.Lifecycle != "" {
		q.Set("lifecycle", o.Lifecycle)
	}
	if o.Available != nil {
		q.Set("available", strconv.FormatBool(*o.Available))
	}
	return encodeQuery(q)
}

// encodeQuery returns the query with its "?", or nothing when there is none.
func encodeQuery(q url.Values) string {
	if len(q) == 0 {
		return ""
	}
	return "?" + q.Encode()
}

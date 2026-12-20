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
	body, err := json.Marshal(triggerBody{Input: o.Input, Priority: o.Priority})
	if err != nil {
		return Run{}, false, fmt.Errorf("client: trigger run: encode request: %w", err)
	}
	status, err := c.api.Do(ctx, httpapi.Request{
		Method:      http.MethodPost,
		Path:        pipelinePath(namespace, pipeline) + "/runs",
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
	if err := c.api.JSON(ctx, http.MethodGet, runPath(runID), c.timeout, nil, &run); err != nil {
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
	if err := c.api.JSON(ctx, http.MethodPost, runPath(runID)+"/cancel", c.timeout, nil, &run); err != nil {
		return Run{}, fmt.Errorf("client: cancel run: %w", err)
	}
	return run, nil
}

// ListRuns returns one page of runs, newest first. Follow RunPage.NextCursor to read the rest.
func (c *Client) ListRuns(ctx context.Context, o ListRunsOptions) (RunPage, error) {
	var page RunPage
	if err := c.api.JSON(ctx, http.MethodGet, "/v1/runs"+o.query(), c.timeout, nil, &page); err != nil {
		return RunPage{}, fmt.Errorf("client: list runs: %w", err)
	}
	return page, nil
}

// ListPipelines returns the pipelines of namespace, or of every namespace when namespace is empty.
func (c *Client) ListPipelines(ctx context.Context, namespace string) ([]Pipeline, error) {
	path := "/v1/pipelines"
	if namespace != "" {
		path += "?" + url.Values{"namespace": {namespace}}.Encode()
	}
	var list pipelineList
	if err := c.api.JSON(ctx, http.MethodGet, path, c.timeout, nil, &list); err != nil {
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
	if len(q) == 0 {
		return ""
	}
	return "?" + q.Encode()
}

// pipelinePath escapes both segments so a name cannot address another route.
func pipelinePath(namespace, name string) string {
	return "/v1/pipelines/" + url.PathEscape(namespace) + "/" + url.PathEscape(name)
}

// runPath escapes the id for the same reason as pipelinePath.
func runPath(runID string) string {
	return "/v1/runs/" + url.PathEscape(runID)
}

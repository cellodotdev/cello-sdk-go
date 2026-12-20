package client_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	cello "github.com/cellodotdev/cello-sdk-go"
	"github.com/cellodotdev/cello-sdk-go/client"
)

const runID = "01990000-0000-7000-8000-000000000000"

// runJSON is a run body as the orchestrator encodes it, with the stages GetRun adds.
func runJSON(state client.RunState) string {
	return fmt.Sprintf(`{"id":%q,"namespace":"cello-dev","pipeline":"customer-email","state":%q,`+
		`"stage":"fetch-template","stageIndex":0,"stageCount":2,"failedTasks":0,"priority":0,`+
		`"startedAt":"2026-12-05T12:00:00Z","stages":[]}`, runID, state)
}

func errJSON(code, message string) string {
	return fmt.Sprintf(`{"code":%q,"error":%q}`, code, message)
}

func respond(w http.ResponseWriter, status int, body string) {
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

// seen is one request as the test server received it.
type seen struct {
	method, path string
	query        url.Values
	header       http.Header
	body         string
}

// recorder keeps the requests a handler received. Handlers run on server goroutines, so the
// lock is what makes reading them from the test goroutine race-free.
type recorder struct {
	mu   sync.Mutex
	reqs []seen
}

func (rec *recorder) record(r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	rec.mu.Lock()
	defer rec.mu.Unlock()
	rec.reqs = append(rec.reqs, seen{
		method: r.Method,
		path:   r.URL.EscapedPath(),
		query:  r.URL.Query(),
		header: r.Header.Clone(),
		body:   string(body),
	})
}

func (rec *recorder) requests() []seen {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return slices.Clone(rec.reqs)
}

// newClient serves h over httptest and returns a Client pointed at it.
func newClient(t *testing.T, h http.Handler) *client.Client {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	c, err := client.New(client.Options{BaseURL: srv.URL, HTTPClient: srv.Client()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

// memTransport serves requests from a handler without a socket, so a test can run in a
// testing/synctest bubble, where httptest servers cannot.
type memTransport struct{ h http.Handler }

func (m memTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	m.h.ServeHTTP(rec, req)
	resp := rec.Result()
	resp.Request = req
	return resp, nil
}

// newMemClient is newClient over memTransport.
func newMemClient(t *testing.T, h http.Handler) *client.Client {
	t.Helper()
	c, err := client.New(client.Options{BaseURL: "http://orchestrator.test", HTTPClient: &http.Client{Transport: memTransport{h}}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

// response is one scripted reply.
type response struct {
	status int
	body   string
}

// replies answers the nth request with rs[n], repeating the last reply once they run out.
func replies(rs ...response) (http.HandlerFunc, *atomic.Int32) {
	var calls atomic.Int32
	return func(w http.ResponseWriter, _ *http.Request) {
		i := min(int(calls.Add(1))-1, len(rs)-1)
		respond(w, rs[i].status, rs[i].body)
	}, &calls
}

func TestNew(t *testing.T) {
	tests := []struct {
		name    string
		env     string
		opts    client.Options
		wantErr string
	}{
		{name: "env var is used when no option is set", env: "http://orchestrator.cello.svc:8080"},
		{
			name: "option wins over env var",
			env:  "ftp://not-used",
			opts: client.Options{BaseURL: "http://orchestrator.cello.svc:8080"},
		},
		{name: "unset", wantErr: "client: CELLO_ORCHESTRATOR_URL is not set"},
		{name: "invalid scheme", opts: client.Options{BaseURL: "ftp://orchestrator"}, wantErr: "client: orchestrator URL:"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("CELLO_ORCHESTRATOR_URL", tt.env)
			_, err := client.New(tt.opts)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				return
			}
			if err == nil || !strings.HasPrefix(err.Error(), tt.wantErr) {
				t.Fatalf("New error = %v, want prefix %q", err, tt.wantErr)
			}
		})
	}
}

func TestTriggerRun(t *testing.T) {
	const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	headerNames := []string{"Idempotency-Key", "Concurrency-Key", "traceparent", "tracestate"}
	tests := []struct {
		name        string
		status      int
		opts        client.TriggerOptions
		wantCreated bool
		wantBody    string
		wantHeader  map[string]string
	}{
		{
			name:   "all options start a new run",
			status: http.StatusCreated,
			opts: client.TriggerOptions{
				Input:          map[string]string{"template": "welcome"},
				Priority:       5,
				IdempotencyKey: "order-42",
				ConcurrencyKey: "daily",
				Traceparent:    traceparent,
				Tracestate:     "vendor=1",
			},
			wantCreated: true,
			wantBody:    `{"input":{"template":"welcome"},"priority":5}`,
			wantHeader: map[string]string{
				"Idempotency-Key": "order-42",
				"Concurrency-Key": "daily",
				"traceparent":     traceparent,
				"tracestate":      "vendor=1",
			},
		},
		{
			name:        "repeated idempotency key returns the existing run",
			status:      http.StatusOK,
			opts:        client.TriggerOptions{IdempotencyKey: "order-42"},
			wantCreated: false,
			wantBody:    `{}`,
			wantHeader:  map[string]string{"Idempotency-Key": "order-42"},
		},
		{
			name:        "no options send an empty body and no optional headers",
			status:      http.StatusCreated,
			wantCreated: true,
			wantBody:    `{}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var rec recorder
			c := newClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				rec.record(r)
				respond(w, tt.status, runJSON(client.RunRunning))
			}))

			run, created, err := c.TriggerRun(t.Context(), "cello-dev", "customer-email", tt.opts)
			if err != nil {
				t.Fatalf("TriggerRun: %v", err)
			}
			reqs := rec.requests()
			if len(reqs) != 1 {
				t.Fatalf("server saw %d requests, want 1", len(reqs))
			}
			got := reqs[0]
			if got.method != http.MethodPost || got.path != "/v1/pipelines/cello-dev/customer-email/runs" {
				t.Fatalf("request = %s %s", got.method, got.path)
			}
			if got.body != tt.wantBody {
				t.Fatalf("body = %s, want %s", got.body, tt.wantBody)
			}
			for _, k := range headerNames {
				if v := got.header.Get(k); v != tt.wantHeader[k] {
					t.Fatalf("header %s = %q, want %q", k, v, tt.wantHeader[k])
				}
			}
			if created != tt.wantCreated {
				t.Fatalf("created = %v, want %v", created, tt.wantCreated)
			}
			if run.ID != runID || run.State != client.RunRunning {
				t.Fatalf("run = %s %s, want %s running", run.ID, run.State, runID)
			}
		})
	}
}

func TestTriggerRunSuspendedPipeline(t *testing.T) {
	c := newClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		respond(w, http.StatusConflict, errJSON("pipeline_suspended", "pipeline is suspended"))
	}))
	_, _, err := c.TriggerRun(t.Context(), "cello-dev", "customer-email", client.TriggerOptions{})
	if !errors.Is(err, cello.ErrConflict) {
		t.Fatalf("error = %v, want ErrConflict", err)
	}
	var ce *cello.Error
	if !errors.As(err, &ce) || ce.Code != "pipeline_suspended" {
		t.Fatalf("error = %v, want Code pipeline_suspended", err)
	}
}

func TestGetRunErrorClasses(t *testing.T) {
	tests := []struct {
		name            string
		status          int
		body            string
		wantCode        string
		wantNotFound    bool
		wantUnavailable bool
	}{
		{
			name:         "unknown run",
			status:       http.StatusNotFound,
			body:         errJSON("run_not_found", "run not found"),
			wantCode:     "run_not_found",
			wantNotFound: true,
		},
		{
			name:            "orchestrator error is retryable",
			status:          http.StatusServiceUnavailable,
			body:            errJSON("internal", "internal error"),
			wantUnavailable: true,
		},
		{
			name:     "invalid request is not retryable",
			status:   http.StatusBadRequest,
			body:     errJSON("invalid_request", "bad request"),
			wantCode: "invalid_request",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				respond(w, tt.status, tt.body)
			}))
			_, err := c.GetRun(t.Context(), runID)
			if got := errors.Is(err, cello.ErrNotFound); got != tt.wantNotFound {
				t.Fatalf("ErrNotFound = %v, want %v (err %v)", got, tt.wantNotFound, err)
			}
			if got := errors.Is(err, cello.ErrUnavailable); got != tt.wantUnavailable {
				t.Fatalf("ErrUnavailable = %v, want %v (err %v)", got, tt.wantUnavailable, err)
			}
			if tt.wantCode == "" {
				return
			}
			var ce *cello.Error
			if !errors.As(err, &ce) || ce.Code != tt.wantCode {
				t.Fatalf("error = %v, want Code %s", err, tt.wantCode)
			}
		})
	}
}

func TestUnreachableOrchestratorIsUnavailable(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	base := srv.URL
	srv.Close()
	c, err := client.New(client.Options{BaseURL: base})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, err = c.GetRun(t.Context(), runID)
	if !errors.Is(err, cello.ErrUnavailable) {
		t.Fatalf("error = %v, want ErrUnavailable", err)
	}
}

func TestRunIDIsPathEscaped(t *testing.T) {
	var rec recorder
	c := newClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.record(r)
		respond(w, http.StatusNotFound, errJSON("run_not_found", "run not found"))
	}))
	_, _ = c.GetRun(t.Context(), "x/cancel")
	reqs := rec.requests()
	if len(reqs) != 1 || reqs[0].path != "/v1/runs/x%2Fcancel" {
		t.Fatalf("requests = %+v, want one request to /v1/runs/x%%2Fcancel", reqs)
	}
}

func TestWaitRun(t *testing.T) {
	tests := []struct {
		name      string
		replies   []response
		wantState client.RunState
		wantErr   error
		wantCalls int32
	}{
		{
			name: "polls until the run succeeds",
			replies: []response{
				{http.StatusOK, runJSON(client.RunRunning)},
				{http.StatusOK, runJSON(client.RunRunning)},
				{http.StatusOK, runJSON(client.RunSucceeded)},
			},
			wantState: client.RunSucceeded,
			wantCalls: 3,
		},
		{
			name:      "returns a failed run",
			replies:   []response{{http.StatusOK, runJSON(client.RunFailed)}},
			wantState: client.RunFailed,
			wantCalls: 1,
		},
		{
			name: "retries a poll that finds the orchestrator unavailable",
			replies: []response{
				{http.StatusServiceUnavailable, errJSON("internal", "internal error")},
				{http.StatusOK, runJSON(client.RunSucceeded)},
			},
			wantState: client.RunSucceeded,
			wantCalls: 2,
		},
		{
			name:      "other errors end the wait",
			replies:   []response{{http.StatusNotFound, errJSON("run_not_found", "run not found")}},
			wantErr:   cello.ErrNotFound,
			wantCalls: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, calls := replies(tt.replies...)
			c := newClient(t, handler)

			got, err := c.WaitRun(t.Context(), runID, client.WaitOptions{Interval: time.Millisecond})
			if tt.wantErr == nil {
				if err != nil {
					t.Fatalf("WaitRun: %v", err)
				}
				if got.State != tt.wantState {
					t.Fatalf("state = %s, want %s", got.State, tt.wantState)
				}
			} else if !errors.Is(err, tt.wantErr) {
				t.Fatalf("WaitRun error = %v, want %v", err, tt.wantErr)
			}
			if n := calls.Load(); n != tt.wantCalls {
				t.Fatalf("polls = %d, want %d", n, tt.wantCalls)
			}
		})
	}
}

func TestWaitRunStopsWhenContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	c := newClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		cancel()
		respond(w, http.StatusOK, runJSON(client.RunRunning))
	}))
	_, err := c.WaitRun(ctx, runID, client.WaitOptions{Interval: time.Millisecond})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitRun error = %v, want context.Canceled", err)
	}
}

func TestCancelRun(t *testing.T) {
	var rec recorder
	c := newClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.record(r)
		respond(w, http.StatusOK, runJSON(client.RunCancelled))
	}))
	run, err := c.CancelRun(t.Context(), runID)
	if err != nil {
		t.Fatalf("CancelRun: %v", err)
	}
	reqs := rec.requests()
	if len(reqs) != 1 || reqs[0].method != http.MethodPost || reqs[0].path != "/v1/runs/"+runID+"/cancel" {
		t.Fatalf("requests = %+v, want one POST to the cancel route", reqs)
	}
	if run.State != client.RunCancelled {
		t.Fatalf("state = %s, want cancelled", run.State)
	}
}

func TestListRuns(t *testing.T) {
	var rec recorder
	c := newClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.record(r)
		respond(w, http.StatusOK, `{"runs":[`+runJSON(client.RunFailed)+`],"nextCursor":"next-page"}`)
	}))
	after := time.Date(2026, 12, 5, 12, 0, 0, 500000000, time.UTC)
	page, err := c.ListRuns(t.Context(), client.ListRunsOptions{
		Namespace:     "cello-dev",
		Pipeline:      "customer-email",
		State:         client.RunFailed,
		StartedAfter:  after,
		StartedBefore: after.Add(time.Hour),
		Limit:         20,
		Cursor:        "abc",
	})
	if err != nil {
		t.Fatalf("ListRuns: %v", err)
	}
	reqs := rec.requests()
	if len(reqs) != 1 {
		t.Fatalf("server saw %d requests, want 1", len(reqs))
	}
	want := map[string]string{
		"namespace":     "cello-dev",
		"pipeline":      "customer-email",
		"state":         "failed",
		"startedAfter":  "2026-12-05T12:00:00.5Z",
		"startedBefore": "2026-12-05T13:00:00.5Z",
		"limit":         "20",
		"cursor":        "abc",
	}
	for k, v := range want {
		if got := reqs[0].query.Get(k); got != v {
			t.Fatalf("query %s = %q, want %q", k, got, v)
		}
	}
	if len(reqs[0].query) != len(want) {
		t.Fatalf("query = %v, want only the set filters", reqs[0].query)
	}
	if page.NextCursor != "next-page" || len(page.Runs) != 1 || page.Runs[0].ID != runID {
		t.Fatalf("page = %+v", page)
	}
}

func TestListRunsWithoutFiltersSendsNoQuery(t *testing.T) {
	var rec recorder
	c := newClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.record(r)
		respond(w, http.StatusOK, `{"runs":[]}`)
	}))
	if _, err := c.ListRuns(t.Context(), client.ListRunsOptions{}); err != nil {
		t.Fatalf("ListRuns: %v", err)
	}
	reqs := rec.requests()
	if len(reqs) != 1 || len(reqs[0].query) != 0 {
		t.Fatalf("requests = %+v, want one request without a query", reqs)
	}
}

func TestListPipelines(t *testing.T) {
	const body = `{"pipelines":[{"namespace":"cello-dev","name":"customer-email","generation":2,` +
		`"stageCount":2,"observedAt":"2026-12-05T11:00:00Z"}]}`
	tests := []struct {
		name      string
		namespace string
		wantQuery string
	}{
		{name: "one namespace", namespace: "cello-dev", wantQuery: "cello-dev"},
		{name: "all namespaces", namespace: "", wantQuery: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var rec recorder
			c := newClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				rec.record(r)
				respond(w, http.StatusOK, body)
			}))
			pipelines, err := c.ListPipelines(t.Context(), tt.namespace)
			if err != nil {
				t.Fatalf("ListPipelines: %v", err)
			}
			reqs := rec.requests()
			if len(reqs) != 1 || reqs[0].query.Get("namespace") != tt.wantQuery {
				t.Fatalf("requests = %+v, want namespace query %q", reqs, tt.wantQuery)
			}
			if len(pipelines) != 1 || pipelines[0].Name != "customer-email" || pipelines[0].Generation != 2 {
				t.Fatalf("pipelines = %+v", pipelines)
			}
		})
	}
}

func TestTriggerRunRateLimited(t *testing.T) {
	var calls atomic.Int32
	c := newClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Retry-After", "7")
		respond(w, http.StatusTooManyRequests, errJSON("rate_limited", "rate limited"))
	}))
	_, _, err := c.TriggerRun(t.Context(), "cello-dev", "customer-email", client.TriggerOptions{})
	if !errors.Is(err, cello.ErrRateLimited) || errors.Is(err, cello.ErrUnavailable) {
		t.Fatalf("TriggerRun error = %v, want ErrRateLimited and not ErrUnavailable", err)
	}
	var ce *cello.Error
	if !errors.As(err, &ce) || ce.RetryAfter != 7*time.Second {
		t.Fatalf("RetryAfter = %v, want 7s", ce)
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("requests = %d, want exactly one: a 429 is not retried", n)
	}
}

func TestWaitRunWaitsForRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		var first, second time.Time
		c := newMemClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			switch calls.Add(1) {
			case 1:
				first = time.Now()
				w.Header().Set("Retry-After", "2")
				respond(w, http.StatusServiceUnavailable, errJSON("unavailable", "unavailable"))
			default:
				second = time.Now()
				respond(w, http.StatusOK, runJSON(client.RunSucceeded))
			}
		}))
		if _, err := c.WaitRun(t.Context(), runID, client.WaitOptions{Interval: time.Millisecond}); err != nil {
			t.Fatalf("WaitRun: %v", err)
		}
		if got := second.Sub(first); got < 2*time.Second {
			t.Fatalf("second poll came %v after the 503, want at least the announced 2s", got)
		}
	})
}

func TestNoCredentialsIgnoresTheEnvironment(t *testing.T) {
	t.Setenv(cello.TokenEnv, "s3cr3t-token-value")
	var rec recorder
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.record(r)
		respond(w, http.StatusOK, runJSON(client.RunRunning))
	}))
	t.Cleanup(srv.Close)
	c, err := client.New(client.Options{BaseURL: srv.URL, Credentials: cello.NoCredentials{}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetRun(t.Context(), runID); err != nil {
		t.Fatal(err)
	}
	reqs := rec.requests()
	if len(reqs) != 1 || reqs[0].header.Get("Authorization") != "" {
		t.Fatalf("requests = %+v, want one without an Authorization header", reqs)
	}
}

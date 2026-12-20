package workertest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cellodotdev/cello-sdk-go/worker"
)

// defaultFeatures are the nine features of protocol 1.1.
var defaultFeatures = []string{"stop-list", "deadline", "result-retry", "stage-pause", "task-metadata", "drain", "payload-ref", "trace-context", "queue-scope"}

type config struct {
	features      []string
	version       string
	heartbeat     int
	workerTimeout int
	poll          int
	maxInline     int64
	maxPayload    int64
}

// Option configures an Orchestrator.
type Option func(*config)

// WithFeatures sets the features a 1.1 session advertises; none turns them all off.
func WithFeatures(names ...string) Option {
	return func(c *config) { c.features = slices.Clone(names) }
}

// WithProtocolVersion sets the highest protocol version the orchestrator supports: "1.1" (the
// default) or "1.0". The empty string models an orchestrator that predates negotiation: its
// register response has no protocolVersion and no features.
func WithProtocolVersion(v string) Option {
	return func(c *config) { c.version = v }
}

// WithTimings sets the heartbeat interval, the worker timeout and the poll hold, in seconds.
func WithTimings(heartbeat, workerTimeout, poll int) Option {
	return func(c *config) { c.heartbeat, c.workerTimeout, c.poll = heartbeat, workerTimeout, poll }
}

// WithPayloadLimits sets maxInlineBytes and maxPayloadBytes. Payloads by reference need
// maxPayload above 0.
func WithPayloadLimits(maxInline, maxPayload int64) Option {
	return func(c *config) { c.maxInline, c.maxPayload = maxInline, maxPayload }
}

// Registration is one accepted POST /v1/workers.
type Registration struct {
	Name             string
	Tasks            []string
	Capacity         int
	Lifecycle        string
	ProtocolVersions []string
	WorkerID         string
	Scope            *worker.Scope // nil: the worker registered without a scope
}

// Request is one request the orchestrator received, in arrival order.
type Request struct {
	At     time.Time // when it arrived; virtual time inside a synctest bubble
	Method string
	Path   string
	Body   []byte
	Header http.Header
}

type failure struct {
	method, suffix string
	left           int
	status         int
	retryAfter     int // seconds; zero: the status default; negative: no header
}

type workerState struct {
	id       string
	version  string // negotiated: "1.0" or "1.1"
	capacity int
	tasks    []string
	single   bool
	draining bool
	scope    *worker.Scope
}

type taskState struct {
	Task
	state       string // queued, assigned, succeeded, failed, cancelled
	input       json.RawMessage
	inputRef    bool
	attempt     int
	assignments int           // how often the task was handed to a worker
	timeout     time.Duration // what a delivery may take, from the Deadline given at Enqueue; zero: no timeout
	workerID    string
	assignedAt  time.Time
	notBefore   time.Time
	errMessage  string
	seq         int
}

// Orchestrator is an in-memory orchestrator that implements the worker routes of
// docs/protocol/worker-v1.md. It is an http.Handler, and an http.RoundTripper that serves
// requests without a socket. Create it with NewOrchestrator.
type Orchestrator struct {
	cfg config
	mux *http.ServeMux

	mu       sync.Mutex
	seq      int
	wake     chan struct{} // closed and replaced when state changes
	workers  map[string]*workerState
	tasks    map[string]*taskState
	order    []*taskState
	regs     []Registration
	reqs     []Request
	results  []Result
	failures []*failure
	payloads map[string][]byte
}

// NewOrchestrator returns an orchestrator speaking protocol 1.1 with the timings 1 s heartbeat,
// 30 s worker timeout and 2 s poll hold. Inside a testing/synctest bubble, create it inside
// the bubble: the poll hold uses timers and channels.
func NewOrchestrator(opts ...Option) *Orchestrator {
	o := &Orchestrator{
		cfg: config{
			features: slices.Clone(defaultFeatures), version: "1.1",
			heartbeat: 1, workerTimeout: 30, poll: 2, maxInline: 1 << 20,
		},
		wake:     make(chan struct{}),
		workers:  map[string]*workerState{},
		tasks:    map[string]*taskState{},
		payloads: map[string][]byte{},
	}
	for _, opt := range opts {
		opt(&o.cfg)
	}
	o.mux = http.NewServeMux()
	o.routes()
	return o
}

// URL is the base URL workers use; it resolves only through Client.
func (o *Orchestrator) URL() string { return "http://orchestrator.test" }

// Client returns an HTTP client that sends requests to the orchestrator in memory.
func (o *Orchestrator) Client() *http.Client { return &http.Client{Transport: o} }

// RoundTrip serves req in memory. It returns the request context's error when the context ended,
// as a real transport does.
func (o *Orchestrator) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	o.ServeHTTP(rec, req)
	if req.Body != nil {
		_ = req.Body.Close()
	}
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	resp := rec.Result()
	resp.Request = req
	return resp, nil
}

// ServeHTTP records the request and serves it.
func (o *Orchestrator) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body []byte
	if r.Body != nil {
		body, _ = io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
	}
	o.mu.Lock()
	o.reqs = append(o.reqs, Request{At: time.Now(), Method: r.Method, Path: r.URL.Path, Body: body, Header: r.Header.Clone()})
	f := o.injectedFailure(r)
	o.mu.Unlock()
	if f != nil {
		writeFailure(w, r, f.status, f.retryAfter)
		return
	}
	o.mux.ServeHTTP(w, r)
}

// injectedFailure consumes one FailNext rule that matches r and returns it. Callers hold o.mu.
func (o *Orchestrator) injectedFailure(r *http.Request) *failure {
	for _, f := range o.failures {
		if f.left > 0 && f.method == r.Method && strings.HasSuffix(r.URL.Path, f.suffix) {
			f.left--
			return f
		}
	}
	return nil
}

// writeFailure answers with the protocol's error body for status. 429 and 503 carry the
// Retry-After the orchestrator sends: 1 second for a rate limit and a draining orchestrator, 5
// seconds for an unavailable one. retryAfter overrides it: negative sends no header.
func writeFailure(w http.ResponseWriter, r *http.Request, status, retryAfter int) {
	code := "internal"
	msg := "internal error"
	wait := 0
	switch status {
	case http.StatusBadRequest:
		code, msg = "invalid_request", "invalid request"
	case http.StatusUnauthorized:
		code, msg = "unauthenticated", "unauthenticated"
	case http.StatusForbidden:
		code, msg = "forbidden", "forbidden"
	case http.StatusConflict:
		code, msg = "task_not_assigned", "task is not assigned to this worker"
	case http.StatusNotFound:
		code, msg = "worker_not_found", "worker not found"
		if strings.HasSuffix(r.URL.Path, "/input") {
			code, msg = "payload_not_found", "payload not found"
		}
	case http.StatusRequestEntityTooLarge:
		code, msg = "payload_too_large", "payload too large"
	case http.StatusTooManyRequests:
		code, msg, wait = "rate_limited", "rate limited", 1
	case http.StatusServiceUnavailable:
		code, msg, wait = "unavailable", "unavailable", 5
		if strings.HasSuffix(r.URL.Path, "/poll") {
			code, msg, wait = "shutting_down", "shutting down", 1
		}
	}
	if retryAfter != 0 {
		wait = max(retryAfter, 0)
	}
	if wait > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(wait))
	}
	writeError(w, status, code, msg)
}

// FailNext makes the next n requests with the given method whose path ends in pathSuffix answer
// status with the protocol's error body, without touching any state. A 429 or 503 carries the
// Retry-After the orchestrator sends: 1 second, or 5 for a 503 that is not a poll's.
func (o *Orchestrator) FailNext(method, pathSuffix string, n, status int) {
	o.FailNextRetryAfter(method, pathSuffix, n, status, 0)
}

// FailNextRetryAfter is FailNext with a chosen Retry-After header, in seconds. Zero keeps the
// default of the status; a negative value sends no header.
func (o *Orchestrator) FailNextRetryAfter(method, pathSuffix string, n, status, retryAfterSeconds int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.failures = append(o.failures, &failure{method: method, suffix: pathSuffix, left: n, status: status, retryAfter: retryAfterSeconds})
}

// notify wakes every held poll and WaitResults. Callers hold o.mu.
func (o *Orchestrator) notify() {
	close(o.wake)
	o.wake = make(chan struct{})
}

// nextID returns a deterministic UUID. Callers hold o.mu.
func (o *Orchestrator) nextID() string {
	o.seq++
	return fmt.Sprintf("00000000-0000-4000-8000-%012x", o.seq)
}

// Registrations lists every accepted registration in order.
func (o *Orchestrator) Registrations() []Registration {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.regs)
}

// Requests lists every request received, in arrival order, including injected failures.
func (o *Orchestrator) Requests() []Request {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.reqs)
}

// Results lists the results the orchestrator accepted, in order.
func (o *Orchestrator) Results() []Result {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.results)
}

// WaitResults blocks until n results were accepted or ctx ends, and returns them.
func (o *Orchestrator) WaitResults(ctx context.Context, n int) ([]Result, error) {
	for {
		o.mu.Lock()
		if len(o.results) >= n {
			res := slices.Clone(o.results)
			o.mu.Unlock()
			return res, nil
		}
		wake := o.wake
		o.mu.Unlock()
		select {
		case <-wake:
		case <-ctx.Done():
			return nil, fmt.Errorf("workertest: waiting for %d results: %w", n, ctx.Err())
		}
	}
}

// ForgetWorkers makes every known worker id answer 404 worker_not_found, as after an
// orchestrator restart. Tasks assigned to them go back to the queue.
func (o *Orchestrator) ForgetWorkers() {
	o.mu.Lock()
	defer o.mu.Unlock()
	for id := range o.workers {
		o.removeWorker(id, false)
	}
	o.notify()
}

// Stop ends an assigned task as if its run had been cancelled: it is no longer assigned, so the
// next heartbeat that lists it answers with it in stopTaskIds.
func (o *Orchestrator) Stop(taskID string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if t, ok := o.tasks[taskID]; ok && (t.state == stateAssigned || t.state == stateQueued) {
		t.state, t.workerID = stateCancelled, ""
		o.notify()
	}
}

const (
	stateQueued    = "queued"
	stateAssigned  = "assigned"
	stateSucceeded = "succeeded"
	stateFailed    = "failed"
	stateCancelled = "cancelled"
)

// removeWorker forgets a worker and puts its assigned tasks back in the queue. Callers hold o.mu.
func (o *Orchestrator) removeWorker(id string, countDelivery bool) {
	delete(o.workers, id)
	for _, t := range o.order {
		if t.state == stateAssigned && t.workerID == id {
			o.release(t, countDelivery)
		}
	}
}

// release returns an assigned task to the queue. A counted release (a lost delivery) fails a task
// that used all its attempts; an uncounted one (a deliberate deregistration) gives the attempt back.
// Callers hold o.mu.
func (o *Orchestrator) release(t *taskState, counted bool) {
	t.workerID = ""
	if !counted {
		t.attempt--
		t.state = stateQueued
		return
	}
	if t.attempt >= max(t.MaxAttempts, 3) {
		t.state, t.errMessage = stateFailed, "worker lost"
		return
	}
	t.state = stateQueued
}

// sweep expires the tasks whose deadline passed. A timer calls it just after each deadline, which
// stands in for the orchestrator's periodic sweep.
func (o *Orchestrator) sweep() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.expire()
}

// expire fails the assigned tasks whose deadline passed, as a retryable failure with message
// timeout. The fake runs it from a timer at each deadline and again when a heartbeat or a result
// arrives. Callers hold o.mu.
func (o *Orchestrator) expire() {
	now := time.Now()
	for _, t := range o.order {
		if t.state == stateAssigned && !t.Deadline.IsZero() && now.After(t.Deadline) {
			t.errMessage = "timeout"
			o.settle(t, resultRequest{Status: "failed", Error: &resultError{Message: "timeout"}})
			o.notify()
		}
	}
}

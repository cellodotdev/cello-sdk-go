package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	cello "github.com/cellodotdev/cello-sdk-go"
	"github.com/cellodotdev/cello-sdk-go/internal/httpapi"
)

const (
	deregisterTimeout     = 5 * time.Second
	cancelGrace           = 2 * time.Second // what cancelled handlers get to return before the worker deregisters
	defaultMaxInlineBytes = 1 << 20
	defaultHeartbeat      = 10 * time.Second
	defaultPollTimeout    = 20 * time.Second
)

// protocolVersions are the versions this runtime speaks, offered at registration.
var protocolVersions = []string{"1.0", "1.1"}

type registerResponse struct {
	WorkerID                 string   `json:"workerId"`
	HeartbeatIntervalSeconds int      `json:"heartbeatIntervalSeconds"`
	PollTimeoutSeconds       int      `json:"pollTimeoutSeconds"`
	MaxInlineBytes           int64    `json:"maxInlineBytes"`
	MaxPayloadBytes          int64    `json:"maxPayloadBytes"`
	ProtocolVersion          string   `json:"protocolVersion"`
	Features                 []string `json:"features"`
}

type pollResponse struct {
	Tasks []Task `json:"tasks"`
}

type session struct {
	p               *pool
	w               *Worker
	id              string
	log             *slog.Logger
	slots           chan struct{}   // one token per running task, plus one held while polling
	handlers        sync.WaitGroup  // running handlers
	taskCtx         context.Context // not cancelled by shutdown; cancelled when the session is lost
	maxInlineBytes  int64
	maxPayloadBytes int64
	features        map[string]bool // what the orchestrator advertised at registration

	mu       sync.Mutex
	active   map[string]*activeTask // ids received and not yet reported
	finished bool                   // single-task: the orchestrator accepted the first result
	taskErr  error                  // single-task: what Run returns for that result

	endOnce   sync.Once
	ended     chan struct{} // closed when the orchestrator ended the session: lost, or credentials refused
	endErr    error         // why; written before ended closes
	stopPoll  context.CancelFunc
	stopTasks context.CancelCauseFunc
}

// activeTask is the session's handle on a task between receipt and report.
type activeTask struct {
	cancel  context.CancelCauseFunc // ends the handler context
	stopped chan struct{}           // closed when the stop list names the task
}

// end stops the session for a reason the orchestrator imposed: the handlers are cancelled with
// cause, polling stops and Run's pool returns cause. Only the first call counts.
func (s *session) end(cause error) {
	s.endOnce.Do(func() {
		s.endErr = cause
		close(s.ended)
		s.stopTasks(cause)
		s.stopPoll()
	})
}

func (s *session) activeIDs() []string {
	ids, _ := s.activeSnapshot()
	return ids
}

// activeSnapshot returns the ids of the active tasks and the entries they belong to, so that a
// heartbeat can later act on exactly the deliveries it reported.
func (s *session) activeSnapshot() ([]string, map[string]*activeTask) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]string, 0, len(s.active))
	entries := make(map[string]*activeTask, len(s.active))
	for id, at := range s.active {
		ids = append(ids, id)
		entries[id] = at
	}
	return ids, entries
}

// start marks the task active and returns the context its handler runs with. The context ends
// when the session is lost (cause ErrSessionLost) or the orchestrator refuses the worker's
// credentials (cause the 401 or 403 error), when the orchestrator stops the task (cause
// ErrTaskStopped), at the task's deadline (cause context.DeadlineExceeded) and on shutdown
// timeout (cause ErrShutdown). The stopped channel of the returned entry closes when the stop
// list names the task.
//
// A task that timed out can be assigned to this worker again while its first delivery is still
// held (see releaseCancelled). The new delivery replaces the old entry and ends the old one, so
// the old goroutine releases its slot instead of waiting for a stop list that will never name it.
func (s *session) start(task Task) (context.Context, *activeTask) {
	ctx, cancel := context.WithCancelCause(s.taskCtx)
	release := cancel
	if !task.Deadline.IsZero() {
		var cancelDeadline context.CancelFunc
		ctx, cancelDeadline = context.WithDeadline(ctx, task.Deadline)
		// The parent first: cancelling the deadline context itself would record context.Canceled as the cause.
		release = func(cause error) { cancel(cause); cancelDeadline() }
	}
	at := &activeTask{cancel: release, stopped: make(chan struct{})}
	s.mu.Lock()
	defer s.mu.Unlock()
	if old, ok := s.active[task.ID]; ok {
		old.cancel(ErrTaskStopped)
		close(old.stopped)
	}
	s.active[task.ID] = at
	return ctx, at
}

// finish releases the context of at and removes it from the active set, unless a newer delivery
// of the same task has replaced it.
func (s *session) finish(id string, at *activeTask) {
	s.mu.Lock()
	defer s.mu.Unlock()
	at.cancel(context.Canceled)
	if s.active[id] == at {
		delete(s.active, id)
	}
}

// stop cancels the handlers of the tasks the orchestrator no longer assigns to this worker and
// removes them from the active set. Their results are dropped. It acts only on the deliveries the
// heartbeat reported (sent): a stop list computed before a task was assigned again must not
// cancel the new delivery. Ids that are not active are ignored.
func (s *session) stop(ids []string, sent map[string]*activeTask) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range ids {
		at, ok := s.active[id]
		if !ok || at != sent[id] {
			continue
		}
		at.cancel(ErrTaskStopped)
		close(at.stopped)
		delete(s.active, id)
	}
}

// session is one registration: register, heartbeat, poll and run until shutdown, loss or completion.
func (p *pool) session(ctx context.Context) error {
	w := p.w
	reg, err := p.register(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return p.shutdownResult() // shut down before registering
		}
		return err
	}
	log := w.o.Logger.With("worker_id", reg.WorkerID)
	log.InfoContext(ctx, "registered", "tasks", p.tasks, "capacity", p.capacity, "protocol_version", reg.ProtocolVersion)

	// Handlers and heartbeats outlive ctx so a shutdown drains instead of aborting running tasks.
	taskCtx, stopTasks := context.WithCancelCause(context.WithoutCancel(ctx))
	defer stopTasks(nil)
	pollCtx, stopPoll := context.WithCancel(ctx)
	defer stopPoll()
	hbCtx, stopHeartbeat := context.WithCancel(taskCtx)
	defer stopHeartbeat()

	maxInline := reg.MaxInlineBytes
	if maxInline == 0 {
		maxInline = defaultMaxInlineBytes
	}
	s := &session{
		p:               p,
		w:               w,
		id:              reg.WorkerID,
		log:             log,
		slots:           make(chan struct{}, p.capacity),
		taskCtx:         taskCtx,
		maxInlineBytes:  maxInline,
		maxPayloadBytes: reg.MaxPayloadBytes,
		features:        make(map[string]bool, len(reg.Features)),
		active:          map[string]*activeTask{},
		ended:           make(chan struct{}),
		stopPoll:        stopPoll,
		stopTasks:       stopTasks,
	}
	for _, f := range reg.Features {
		s.features[f] = true
	}

	heartbeat := defaultHeartbeat
	if reg.HeartbeatIntervalSeconds > 0 {
		heartbeat = time.Duration(reg.HeartbeatIntervalSeconds) * time.Second
	}
	pollTimeout := defaultPollTimeout
	if reg.PollTimeoutSeconds > 0 {
		pollTimeout = time.Duration(reg.PollTimeoutSeconds) * time.Second
	}

	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		s.heartbeat(hbCtx, heartbeat)
	}()

	s.pollLoop(pollCtx, pollTimeout+w.o.PollTimeoutMargin)
	// The drain budget covers the drain request too, so the whole shutdown stays within
	// DrainTimeout plus the grace for cancelled handlers and the deregistration.
	var drainBy time.Time
	if w.o.DrainTimeout > 0 {
		drainBy = time.Now().Add(w.o.DrainTimeout)
	}
	select {
	case <-s.ended:
	default:
		if ctx.Err() != nil {
			s.drain(ctx)
		}
	}
	s.waitForHandlers(drainBy)
	stopHeartbeat()
	<-heartbeatDone

	// The result of a single-task worker comes first: the orchestrator removes the worker when it
	// accepts that result, so a heartbeat in flight at that moment can see a 404 that is not a loss.
	s.mu.Lock()
	finished, taskErr := s.finished, s.taskErr
	s.mu.Unlock()
	if finished {
		return taskErr // no deregistration: the orchestrator already removed the worker
	}
	select {
	case <-s.ended:
		return s.endErr
	default:
	}
	s.deregister(ctx)
	return p.shutdownResult()
}

// shutdownResult is what a pool returns after a graceful shutdown. A single-task worker that is
// shut down before its task was reported did not succeed: reporting nil would let a Kubernetes Job
// count the unfinished task as done.
func (p *pool) shutdownResult() error {
	if p.w.o.Lifecycle == SingleTask {
		return fmt.Errorf("worker: single-task worker shut down before its task was reported: %w", ErrShutdown)
	}
	return nil
}

// deregister removes the worker. The orchestrator gives the tasks still assigned back to the queue.
func (s *session) deregister(ctx context.Context) {
	// ctx is cancelled on shutdown; deregistering needs its own deadline.
	delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), deregisterTimeout)
	defer cancel()
	if err := s.w.api.JSON(delCtx, http.MethodDelete, "/v1/workers/"+s.id, s.w.o.RequestTimeout, nil, nil); err != nil {
		s.log.WarnContext(ctx, "deregister failed", "error", err)
		return
	}
	s.log.InfoContext(ctx, "deregistered")
}

// drain starts the shutdown: it tells an orchestrator that offers the drain feature to assign this
// worker no more tasks. That is best effort; the worker has stopped polling anyway.
func (s *session) drain(ctx context.Context) {
	s.log.InfoContext(ctx, "draining", "active_tasks", len(s.activeIDs()))
	if !s.features[featureDrain] {
		return
	}
	// ctx is cancelled on shutdown; the call needs its own deadline.
	drainCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), deregisterTimeout)
	defer cancel()
	if err := s.w.api.JSON(drainCtx, http.MethodPost, "/v1/workers/"+s.id+"/drain", s.w.o.RequestTimeout, nil, nil); err != nil {
		s.log.WarnContext(ctx, "drain failed", "error", err)
	}
}

// waitForHandlers waits for the running handlers until drainBy (the zero time waits without
// limit). After that it cancels their contexts with ErrShutdown and gives them cancelGrace to
// return; a handler that ignores its context is abandoned so the worker can still deregister and
// give its task back.
func (s *session) waitForHandlers(drainBy time.Time) {
	done := make(chan struct{})
	go func() {
		s.handlers.Wait()
		close(done)
	}()
	var limit <-chan time.Time
	if !drainBy.IsZero() {
		timer := time.NewTimer(time.Until(drainBy))
		defer timer.Stop()
		limit = timer.C
	}
	select {
	case <-done:
		return
	case <-limit:
	}
	s.log.WarnContext(s.taskCtx, "drain timeout; cancelling handlers", "timeout", s.w.o.DrainTimeout)
	s.stopTasks(ErrShutdown)
	grace := time.NewTimer(cancelGrace)
	defer grace.Stop()
	select {
	case <-done:
	case <-grace.C:
		s.log.WarnContext(s.taskCtx, "handlers still running after cancellation", "count", len(s.activeIDs()))
	}
}

// register retries on network errors and 5xx with Options.RegisterBackoff (1s to 10s by default);
// anything else is fatal.
func (p *pool) register(ctx context.Context) (registerResponse, error) {
	w := p.w
	req := map[string]any{
		"name":             w.o.Name,
		"tasks":            p.tasks,
		"capacity":         p.capacity,
		"lifecycle":        w.o.Lifecycle,
		"protocolVersions": protocolVersions,
	}
	if s := w.o.Scope; s != nil {
		req["scope"] = map[string]string{"namespace": s.Namespace, "pipeline": s.Pipeline}
	}
	backoff := w.o.RegisterBackoff
	delay := backoff.Initial
	for {
		var resp registerResponse
		err := w.api.JSON(ctx, http.MethodPost, "/v1/workers", w.o.RequestTimeout, req, &resp)
		if err == nil {
			return resp, nil
		}
		if ctx.Err() != nil {
			return registerResponse{}, ctx.Err()
		}
		if !errors.Is(err, cello.ErrUnavailable) {
			return registerResponse{}, fmt.Errorf("worker: register: %w", err)
		}
		wait := delay
		var ce *cello.Error
		if errors.As(err, &ce) {
			wait = max(delay, ce.RetryAfter)
		}
		w.o.Logger.WarnContext(ctx, "register failed; retrying", "error", err, "delay", wait)
		if !sleep(ctx, wait) {
			return registerResponse{}, ctx.Err()
		}
		delay = min(delay*2, backoff.Max)
	}
}

func (s *session) heartbeat(ctx context.Context, interval time.Duration) {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		var resp struct {
			StopTaskIDs []string `json:"stopTaskIds"`
		}
		next := interval
		sent, err := s.heartbeatCall(ctx, &resp)
		switch {
		case err == nil:
			s.stop(resp.StopTaskIDs, sent)
		case isWorkerNotFound(err):
			s.end(ErrSessionLost)
			return
		case isRefused(err):
			s.log.ErrorContext(ctx, "heartbeat refused; ending the session", "error", err)
			s.end(fmt.Errorf("worker: heartbeat: %w", err))
			return
		case ctx.Err() == nil:
			s.log.WarnContext(ctx, "heartbeat failed", "error", err)
			if wait, ok := announcedWait(err); ok {
				next = max(interval, wait)
			}
		}
		timer.Reset(next)
	}
}

// heartbeatCall sends the active ids. A 1.0 orchestrator answers 204 with no body: no stop list.
func (s *session) heartbeatCall(ctx context.Context, out any) (map[string]*activeTask, error) {
	ids, sent := s.activeSnapshot()
	body, err := json.Marshal(map[string][]string{"activeTaskIds": ids})
	if err != nil {
		return nil, fmt.Errorf("encode heartbeat: %w", err)
	}
	_, err = s.w.api.Do(ctx, httpapi.Request{
		Method: http.MethodPost, Path: "/v1/workers/" + s.id + "/heartbeat", Timeout: s.w.o.RequestTimeout,
		Body: body, ContentType: "application/json",
	}, func(r io.Reader) error {
		if err := json.NewDecoder(r).Decode(out); err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		return nil
	})
	return sent, err
}

// pollLoop polls while capacity is free and starts a handler for every task received.
func (s *session) pollLoop(ctx context.Context, timeout time.Duration) {
	for ctx.Err() == nil {
		// Holding one slot while polling means the orchestrator is only asked when capacity is free.
		select {
		case s.slots <- struct{}{}:
		case <-ctx.Done():
			return
		}

		var resp pollResponse
		err := s.w.api.JSON(ctx, http.MethodPost, "/v1/workers/"+s.id+"/poll", timeout, nil, &resp)
		if err != nil || len(resp.Tasks) == 0 {
			<-s.slots
			switch {
			case err == nil, ctx.Err() != nil:
			case isWorkerNotFound(err):
				s.end(ErrSessionLost)
				return
			case isRefused(err):
				s.log.ErrorContext(ctx, "poll refused; ending the session", "error", err)
				s.end(fmt.Errorf("worker: poll: %w", err))
				return
			default:
				delay := pollRetryDelay(err)
				s.log.WarnContext(ctx, "poll failed", "error", err, "delay", delay)
				sleep(ctx, delay)
			}
			continue
		}

		for i, task := range resp.Tasks {
			task.WorkerID = s.id
			s.taskLog(task).InfoContext(ctx, "task claimed")
			taskCtx, at := s.start(task)
			// The poll slot belongs to the first task. The orchestrator assigns within the capacity it
			// counts as free, so a further task normally finds a slot at once. If it does not, the task
			// waits for one in its own goroutine, active and heartbeated, instead of blocking the poll loop.
			haveSlot := i == 0
			if !haveSlot {
				select {
				case s.slots <- struct{}{}:
					haveSlot = true
				default:
				}
			}
			s.handlers.Go(func() {
				if !haveSlot && !s.acquireSlot(taskCtx, at, task) {
					return
				}
				s.runTask(taskCtx, at, task)
			})
		}
	}
}

// acquireSlot waits for a free slot for a task the orchestrator assigned beyond the capacity the
// worker had. It reports false, after releasing the task, when the task's context ends first.
func (s *session) acquireSlot(ctx context.Context, at *activeTask, task Task) bool {
	select {
	case s.slots <- struct{}{}:
		return true
	case <-ctx.Done():
		defer s.finish(task.ID, at)
		s.releaseCancelled(ctx, at.stopped, task)
		return false
	}
}

func (s *session) runTask(ctx context.Context, at *activeTask, task Task) {
	defer func() { <-s.slots }()
	defer s.finish(task.ID, at)
	stopped := at.stopped

	started := time.Now()
	metrics := s.w.o.Metrics
	metrics.TaskStarted(task.Name)
	status := StatusDropped
	defer func() { metrics.TaskFinished(task.Name, status, time.Since(started)) }()

	if task.InputRef != "" {
		input, err := s.fetchInput(ctx, task)
		if ctx.Err() != nil {
			s.releaseCancelled(ctx, stopped, task)
			return
		}
		if isInputGone(err) {
			// The orchestrator no longer assigns the task here, or it has failed the task itself.
			s.taskLog(task).InfoContext(ctx, "task released", "reason", "input_gone")
			return
		}
		if err != nil {
			status = s.report(task, nil, err)
			return
		}
		task.Input = input
	}

	output, err := s.invoke(context.WithValue(ctx, taskKey{}, task), task)
	if ctx.Err() != nil {
		s.releaseCancelled(ctx, stopped, task)
		return
	}
	status = s.report(task, output, err)
}

// releaseCancelled decides what a task whose context ended is owed. Nothing is reported: a task the
// orchestrator stopped or that was lost no longer expects a result. A task that ran past its
// deadline is different: the orchestrator times it out itself, and a result would race that with
// a 409 at best. The task stays active, and keeps its slot, until the stop list names it, so the
// heartbeats keep saying the delivery was not lost. Without the stop-list feature, or when the
// session ends first, it is released at once.
func (s *session) releaseCancelled(ctx context.Context, stopped <-chan struct{}, task Task) {
	cause := context.Cause(ctx)
	if errors.Is(cause, context.DeadlineExceeded) && s.features[featureStopList] {
		select {
		case <-stopped:
		case <-s.taskCtx.Done():
		}
	}
	reason := "session_lost"
	switch {
	case errors.Is(cause, context.DeadlineExceeded):
		reason = "deadline"
	case errors.Is(cause, ErrTaskStopped):
		reason = "stopped"
	case errors.Is(cause, ErrShutdown):
		reason = "shutdown"
	}
	s.taskLog(task).InfoContext(s.taskCtx, "task released", "reason", reason)
}

// taskLog is the session logger with the attributes that identify a task.
func (s *session) taskLog(t Task) *slog.Logger {
	log := s.log.With("task_id", t.ID, "task_name", t.Name, "attempt", t.Attempt)
	if t.RunID != "" {
		log = log.With("run_id", t.RunID, "namespace", t.Namespace, "pipeline", t.Pipeline, "stage", t.Stage)
	}
	return log
}

// invoke runs the handler for task.Name through the interceptors, turning a missing handler and a
// panic anywhere in the chain into errors.
func (s *session) invoke(ctx context.Context, task Task) (output any, err error) {
	h, ok := s.w.handlers[task.Name]
	if !ok {
		return nil, fmt.Errorf("no handler for task %s", task.Name)
	}
	defer func() {
		if r := recover(); r != nil {
			// The value may hold task data, so only its type is reported; the log has the rest.
			s.taskLog(task).ErrorContext(ctx, "handler panicked", "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
			output, err = nil, fmt.Errorf("panic: value of type %T", r)
		}
	}()
	// The first interceptor is the outermost, so wrap from the last.
	for _, intercept := range slices.Backward(s.w.o.Interceptors) {
		next := h
		h = func(ctx context.Context, t Task) (any, error) { return intercept(ctx, t, next) }
	}
	return h(ctx, task)
}

// report sends the result, retrying network errors and 5xx, and returns the status it reported,
// or StatusDropped when the orchestrator did not take it: a 409 or any other 4xx drops the result.
func (s *session) report(task Task, output any, handlerErr error) string {
	log := s.taskLog(task)
	body, downgrades := newResultBody(output, handlerErr, outcomeSupport{
		resultRetry: s.features[featureResultRetry],
		stagePause:  s.features[featureStagePause],
	})
	for _, d := range downgrades {
		log.WarnContext(s.taskCtx, "outcome downgraded", "outcome", d.outcome, "feature", d.feature)
	}
	failure := handlerErr
	if body.Status == "failed" && failure == nil {
		failure = errors.New(body.Error.Message) // the output could not be encoded
	}
	body, uploadErr := s.payloadBody(task, body)
	if uploadErr != nil {
		failure = uploadErr
	}
	if body.Status == "failed" {
		s.onFailure(task, failure)
	}

	ctx := s.taskCtx
	path := "/v1/workers/" + s.id + "/tasks/" + task.ID + "/result"
	err := retryTransient(ctx, s.w.o.ResultRetry, func() error {
		return s.w.api.JSON(ctx, http.MethodPost, path, s.w.o.RequestTimeout, body, nil)
	})
	if err != nil {
		reason := "result_dropped"
		if isConflict(err) {
			reason = "result_conflict"
		}
		log.WarnContext(ctx, "result dropped", "error", err)
		log.InfoContext(ctx, "task released", "reason", reason)
		return StatusDropped
	}
	log.InfoContext(ctx, "task reported", "status", body.Status)
	if s.w.o.Lifecycle == SingleTask {
		s.mu.Lock()
		s.finished, s.taskErr = true, singleTaskError(body)
		s.mu.Unlock()
		s.stopPoll()
	}
	return body.Status
}

// onFailure calls the OnFailure hook for a result about to be sent as failed. The hook gets a
// context that carries the task and outlives cancellation of the handler's own, and a panic in it
// must not take the worker down.
func (s *session) onFailure(task Task, err error) {
	hook := s.w.o.OnFailure
	if hook == nil {
		return
	}
	ctx := context.WithValue(context.WithoutCancel(s.taskCtx), taskKey{}, task)
	defer func() {
		if r := recover(); r != nil {
			s.taskLog(task).ErrorContext(ctx, "failure hook panicked", "panic", fmt.Sprint(r))
		}
	}()
	hook(ctx, task, err)
}

// payloadBody makes the result body fit the orchestrator's cap on request bodies, maxInlineBytes.
// A failed or retry result gets its message shortened. A succeeded result whose body is too large
// is uploaded through the orchestrator and reported by reference; an orchestrator without payload
// storage, or one that refuses the upload, fails the task non-retryably. The error is set when the
// body was turned into a failure.
func (s *session) payloadBody(task Task, body resultBody) (resultBody, error) {
	if encodedSize(body) <= s.maxInlineBytes {
		return body, nil
	}
	if body.Status != "succeeded" {
		return fitMessage(body, s.maxInlineBytes), nil
	}
	if s.maxPayloadBytes == 0 {
		return tooLarge(len(body.Output), fmt.Sprintf("the orchestrator's body limit of %d bytes, and it stores no payloads", s.maxInlineBytes))
	}
	ref, err := s.putOutput(task, body.Output)
	var ce *cello.Error
	switch {
	case err == nil:
		return resultBody{Status: "succeeded", OutputRef: ref}, nil
	case errors.As(err, &ce) && ce.Status == http.StatusRequestEntityTooLarge:
		return tooLarge(len(body.Output), "the orchestrator's payload limit")
	default:
		return resultBody{Status: "failed", Error: &resultError{Message: err.Error()}}, err
	}
}

// tooLarge is the non-retryable failure for an output the orchestrator cannot take: sending it
// again produces the same output.
func tooLarge(size int, limit string) (resultBody, error) {
	retry := false
	message := fmt.Sprintf("output of %d bytes exceeds %s", size, limit)
	return resultBody{
		Status:    "failed",
		Error:     &resultError{Message: message},
		Retryable: &retry,
	}, errors.New(message)
}

// putOutput uploads an output too large for the result body and returns the reference the
// orchestrator assigned.
func (s *session) putOutput(task Task, output []byte) (string, error) {
	var resp struct {
		OutputRef string `json:"outputRef"`
	}
	path := "/v1/workers/" + s.id + "/tasks/" + task.ID + "/output"
	err := retryTransient(s.taskCtx, s.w.o.ResultRetry, func() error {
		_, err := s.w.api.Do(s.taskCtx, httpapi.Request{
			Method: http.MethodPut, Path: path, Timeout: s.w.o.RequestTimeout, Body: output, ContentType: "application/json",
		}, httpapi.DecodeInto(&resp))
		return err
	})
	if err != nil {
		return "", fmt.Errorf("put output: %w", err)
	}
	if resp.OutputRef == "" {
		return "", errors.New("put output: response has no outputRef")
	}
	return resp.OutputRef, nil
}

// fetchInput downloads the input of a task whose input is stored by reference.
func (s *session) fetchInput(ctx context.Context, task Task) (json.RawMessage, error) {
	var input json.RawMessage
	path := "/v1/workers/" + s.id + "/tasks/" + task.ID + "/input"
	err := retryTransient(ctx, s.w.o.ResultRetry, func() error {
		_, err := s.w.api.Do(ctx, httpapi.Request{Method: http.MethodGet, Path: path, Timeout: s.w.o.RequestTimeout},
			func(r io.Reader) error {
				var err error
				input, err = io.ReadAll(r)
				return err
			})
		return err
	})
	return input, err
}

// isInputGone reports whether the orchestrator dropped the task: it no longer assigns the task to
// this worker, or its input object is gone and the orchestrator has already failed the task.
func isInputGone(err error) bool {
	var ce *cello.Error
	if !errors.As(err, &ce) {
		return false
	}
	return (ce.Status == http.StatusConflict && ce.Code == "task_not_assigned") ||
		(ce.Status == http.StatusNotFound && ce.Code == "payload_not_found")
}

// isConflict reports that the orchestrator no longer assigns the task to this worker.
func isConflict(err error) bool {
	return errors.Is(err, cello.ErrConflict)
}

// isRefused reports that the orchestrator rejected the worker's credentials. Retrying cannot help.
func isRefused(err error) bool {
	return errors.Is(err, cello.ErrUnauthorized) || errors.Is(err, cello.ErrForbidden)
}

// isWorkerNotFound reports that the orchestrator forgot this worker: the session is lost.
func isWorkerNotFound(err error) bool {
	var ce *cello.Error
	return errors.As(err, &ce) && ce.Status == http.StatusNotFound && ce.Code == "worker_not_found"
}

// announcedWait returns the delay a 503 announced with Retry-After.
func announcedWait(err error) (time.Duration, bool) {
	var ce *cello.Error
	if errors.As(err, &ce) && ce.Status == http.StatusServiceUnavailable && ce.RetryAfter > 0 {
		return ce.RetryAfter, true
	}
	return 0, false
}

// pollRetryDelay is how long the poll loop waits after a failed poll. A 503 sets the pace: the
// orchestrator's Retry-After, or when it sent none 1 second while it shuts down and 5 otherwise.
// Other failures wait 1 second.
func pollRetryDelay(err error) time.Duration {
	var ce *cello.Error
	if !errors.As(err, &ce) || ce.Status != http.StatusServiceUnavailable {
		return time.Second
	}
	wait := ce.RetryAfter
	if wait == 0 {
		wait = 5 * time.Second
		if ce.Code == "shutting_down" {
			wait = time.Second
		}
	}
	return max(time.Second, wait)
}

// retryTransient calls fn again after a network error or a 5xx, up to p.MaxAttempts tries with
// doubling delay. A 503 that announces a Retry-After is waited out instead, without using up a
// try: the orchestrator said when to come back, and ctx bounds the wait. Anything else, or a
// cancelled ctx, ends it at once.
func retryTransient(ctx context.Context, p RetryPolicy, fn func() error) error {
	delay := p.InitialDelay
	attempt := 1
	for {
		err := fn()
		if err == nil || !errors.Is(err, cello.ErrUnavailable) || ctx.Err() != nil {
			return err
		}
		if wait, ok := announcedWait(err); ok {
			if !sleep(ctx, max(delay, wait)) {
				return ctx.Err()
			}
			continue
		}
		if attempt >= p.MaxAttempts {
			return err
		}
		if !sleep(ctx, delay) {
			return ctx.Err()
		}
		delay *= 2
		attempt++
	}
}

// sleep waits for d and reports false if ctx ended first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// singleTaskError is what Run returns for the result that ended a single-task worker: nil for
// success, otherwise an error that satisfies errors.Is(err, ErrTaskFailed), and also
// ErrTaskFailedFinal when the result told the orchestrator not to retry the task.
func singleTaskError(body resultBody) error {
	if body.Status == "succeeded" {
		return nil
	}
	message := ""
	if body.Error != nil {
		message = body.Error.Message
	}
	return taskFailedError{final: body.Retryable != nil && !*body.Retryable, message: message}
}

// taskFailedError is the error of a single-task worker whose task did not succeed.
type taskFailedError struct {
	final   bool // the result was sent with retryable false
	message string
}

func (e taskFailedError) Error() string {
	if e.final {
		return "worker: task failed without retry: " + e.message
	}
	return "worker: task failed: " + e.message
}

func (e taskFailedError) Is(target error) bool {
	return target == ErrTaskFailed || (e.final && target == ErrTaskFailedFinal)
}

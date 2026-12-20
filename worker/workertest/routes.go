package workertest

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/cellodotdev/cello-sdk-go/internal/dnsname"
	"github.com/cellodotdev/cello-sdk-go/worker"
)

var (
	uuidPattern     = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	taskNamePattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)
)

func (o *Orchestrator) routes() {
	o.mux.HandleFunc("POST /v1/workers", o.register)
	o.mux.HandleFunc("POST /v1/workers/{id}/heartbeat", o.heartbeat)
	o.mux.HandleFunc("POST /v1/workers/{id}/poll", o.poll)
	o.mux.HandleFunc("POST /v1/workers/{id}/tasks/{task}/result", o.result)
	o.mux.HandleFunc("POST /v1/workers/{id}/drain", o.drain)
	o.mux.HandleFunc("GET /v1/workers/{id}/tasks/{task}/input", o.input)
	o.mux.HandleFunc("PUT /v1/workers/{id}/tasks/{task}/output", o.output)
	o.mux.HandleFunc("DELETE /v1/workers/{id}", o.deregister)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]string{"code": code, "error": msg})
}

func invalid(w http.ResponseWriter, format string, args ...any) {
	writeError(w, http.StatusBadRequest, "invalid_request", fmt.Sprintf(format, args...))
}

func workerNotFound(w http.ResponseWriter) {
	writeError(w, http.StatusNotFound, "worker_not_found", "worker not found")
}

func notAssigned(w http.ResponseWriter) {
	writeError(w, http.StatusConflict, "task_not_assigned", "task is not assigned to this worker")
}

// readBody reads a request body capped at maxInlineBytes, as the orchestrator caps every request
// body at MAX_BODY_BYTES, and answers 413 when it is larger.
func (o *Orchestrator) readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		invalid(w, "read body: %v", err)
		return nil, false
	}
	if int64(len(body)) > o.cfg.maxInline {
		writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body too large")
		return nil, false
	}
	return body, true
}

func (o *Orchestrator) register(w http.ResponseWriter, r *http.Request) {
	body, ok := o.readBody(w, r)
	if !ok {
		return
	}
	var req struct {
		Name             string          `json:"name"`
		Tasks            []string        `json:"tasks"`
		Capacity         *int            `json:"capacity"`
		Lifecycle        string          `json:"lifecycle"`
		ProtocolVersions json.RawMessage `json:"protocolVersions"`
		Scope            *struct {
			Namespace string `json:"namespace"`
			Pipeline  string `json:"pipeline"`
		} `json:"scope"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		invalid(w, "decode body: %v", err)
		return
	}
	capacity := 1
	if req.Capacity != nil {
		capacity = *req.Capacity
	}
	switch {
	case req.Name == "" || len(req.Name) > 253:
		invalid(w, "name is required, 1 to 253 characters")
		return
	case len(req.Tasks) == 0 || len(req.Tasks) > 64:
		invalid(w, "tasks must list 1 to 64 task names")
		return
	case capacity < 1 || capacity > 1024:
		invalid(w, "capacity must be between 1 and 1024")
		return
	case req.Lifecycle != "" && req.Lifecycle != "long-running" && req.Lifecycle != "single-task":
		invalid(w, "lifecycle must be long-running or single-task")
		return
	case req.Lifecycle == "single-task" && capacity != 1:
		invalid(w, "single-task workers need capacity 1")
		return
	}
	seen := map[string]bool{}
	for _, name := range req.Tasks {
		if len(name) > 63 || !taskNamePattern.MatchString(name) || seen[name] {
			invalid(w, "tasks must be unique task names")
			return
		}
		seen[name] = true
	}
	var scope *worker.Scope
	if req.Scope != nil {
		scope = &worker.Scope{Namespace: req.Scope.Namespace, Pipeline: req.Scope.Pipeline}
		switch {
		case scope.Namespace == "" || scope.Pipeline == "":
			invalid(w, "scope needs namespace and pipeline")
			return
		case !dnsname.IsLabel(scope.Namespace):
			invalid(w, "scope.namespace must be a DNS-1123 label")
			return
		case !dnsname.IsSubdomain(scope.Pipeline):
			invalid(w, "scope.pipeline must be a DNS-1123 subdomain")
			return
		}
	}
	offered, err := o.negotiate(req.ProtocolVersions)
	if err != nil {
		invalid(w, "%v", err)
		return
	}

	o.mu.Lock()
	defer o.mu.Unlock()
	id := o.nextID()
	o.workers[id] = &workerState{id: id, version: offered.selected, capacity: capacity, tasks: slices.Clone(req.Tasks), single: req.Lifecycle == "single-task", scope: scope}
	versions := offered.listed
	lifecycle := req.Lifecycle
	if lifecycle == "" {
		lifecycle = "long-running"
	}
	defer o.notify()
	o.regs = append(o.regs, Registration{
		Name: req.Name, Tasks: slices.Clone(req.Tasks), Capacity: capacity, Lifecycle: lifecycle,
		ProtocolVersions: versions, WorkerID: id, Scope: scope,
	})
	resp := map[string]any{
		"workerId":                 id,
		"heartbeatIntervalSeconds": o.cfg.heartbeat,
		"workerTimeoutSeconds":     o.cfg.workerTimeout,
		"pollTimeoutSeconds":       o.cfg.poll,
		"maxInlineBytes":           o.cfg.maxInline,
		"maxPayloadBytes":          o.cfg.maxPayload,
	}
	if o.cfg.version != "" {
		resp["protocolVersion"] = offered.selected
		features := []string{}
		if offered.selected == "1.1" {
			features = slices.Clone(o.cfg.features)
		}
		resp["features"] = features
	}
	writeJSON(w, http.StatusCreated, resp)
}

type negotiation struct {
	selected string
	listed   []string
}

// negotiate picks the highest version both sides speak. An absent or null list means 1.0.
func (o *Orchestrator) negotiate(raw json.RawMessage) (negotiation, error) {
	supported := []string{"1.0"}
	if o.cfg.version == "1.1" {
		supported = append(supported, "1.1")
	}
	text := strings.TrimSpace(string(raw))
	if text == "" || text == "null" {
		return negotiation{selected: "1.0"}, nil
	}
	var listed []string
	if err := json.Unmarshal(raw, &listed); err != nil {
		return negotiation{}, fmt.Errorf("protocolVersions must be an array of strings")
	}
	selected := ""
	for _, v := range listed {
		if slices.Contains(supported, v) && v > selected {
			selected = v
		}
	}
	if selected == "" {
		return negotiation{}, fmt.Errorf("protocolVersions offers no supported version (supported: %s)", strings.Join(supported, ", "))
	}
	return negotiation{selected: selected, listed: listed}, nil
}

func (o *Orchestrator) heartbeat(w http.ResponseWriter, r *http.Request) {
	body, ok := o.readBody(w, r)
	if !ok {
		return
	}
	var req struct {
		ActiveTaskIDs []string `json:"activeTaskIds"`
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	ws, known := o.workers[r.PathValue("id")]
	if !known {
		workerNotFound(w)
		return
	}
	if err := json.Unmarshal(body, &req); err != nil || req.ActiveTaskIDs == nil {
		invalid(w, "activeTaskIds is required")
		return
	}
	for _, id := range req.ActiveTaskIDs {
		if !uuidPattern.MatchString(id) {
			invalid(w, "activeTaskIds entries must be UUIDs")
			return
		}
	}
	o.expire()
	now := time.Now()
	for _, t := range o.order {
		lost := t.state == stateAssigned && t.workerID == ws.id && !slices.Contains(req.ActiveTaskIDs, t.ID) &&
			now.Sub(t.assignedAt) > time.Duration(o.cfg.workerTimeout)*time.Second
		if lost {
			o.release(t, true)
			o.notify()
		}
	}
	stop := []string{}
	for _, id := range req.ActiveTaskIDs {
		if t, ok := o.tasks[id]; !ok || t.state != stateAssigned || t.workerID != ws.id {
			stop = append(stop, id)
		}
	}
	if ws.version != "1.1" {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"stopTaskIds": stop})
}

// claim assigns the queued tasks the worker may take, oldest first, and
// returns the earliest time a delayed matching task becomes due (zero when none). Callers hold o.mu.
func (o *Orchestrator) claim(ws *workerState) (claimed []assignedTask, due time.Time) {
	assigned := 0
	for _, t := range o.order {
		if t.state == stateAssigned && t.workerID == ws.id {
			assigned++
		}
	}
	now := time.Now()
	for _, t := range o.order {
		if t.state != stateQueued || !slices.Contains(ws.tasks, t.Name) {
			continue
		}
		if t.notBefore.After(now) {
			if due.IsZero() || t.notBefore.Before(due) {
				due = t.notBefore
			}
			continue
		}
		if assigned >= ws.capacity {
			break
		}
		t.state, t.workerID, t.assignedAt = stateAssigned, ws.id, now
		if t.assignments > 0 && t.timeout > 0 {
			t.Deadline = now.Add(t.timeout) // every delivery gets its own deadline, as in the orchestrator
		}
		t.attempt++
		t.assignments++
		assigned++
		claimed = append(claimed, t.assigned())
		if !t.Deadline.IsZero() {
			// Just past the deadline, so that expire sees it as passed.
			time.AfterFunc(time.Until(t.Deadline)+time.Millisecond, o.sweep)
		}
	}
	return claimed, due
}

func (o *Orchestrator) poll(w http.ResponseWriter, r *http.Request) {
	hold := time.NewTimer(time.Duration(o.cfg.poll) * time.Second)
	defer hold.Stop()
	for {
		o.mu.Lock()
		ws, known := o.workers[r.PathValue("id")]
		if !known {
			o.mu.Unlock()
			workerNotFound(w)
			return
		}
		if ws.draining {
			o.mu.Unlock()
			writeJSON(w, http.StatusOK, map[string]any{"tasks": []assignedTask{}})
			return
		}
		claimed, due := o.claim(ws)
		wake := o.wake
		o.mu.Unlock()
		if len(claimed) > 0 {
			writeJSON(w, http.StatusOK, map[string]any{"tasks": claimed})
			return
		}

		var dueC <-chan time.Time
		if !due.IsZero() {
			timer := time.NewTimer(time.Until(due))
			defer timer.Stop()
			dueC = timer.C
		}
		select {
		case <-wake:
		case <-dueC:
		case <-hold.C:
			writeJSON(w, http.StatusOK, map[string]any{"tasks": []assignedTask{}})
			return
		case <-r.Context().Done():
			return
		}
	}
}

type resultError struct {
	Message string `json:"message"`
}

type resultRequest struct {
	Status            string          `json:"status"`
	Output            json.RawMessage `json:"output"`
	OutputRef         string          `json:"outputRef"`
	Error             *resultError    `json:"error"`
	Retryable         *bool           `json:"retryable"`
	RetryAfterSeconds *int            `json:"retryAfterSeconds"`
	CountAttempt      *bool           `json:"countAttempt"`
	PauseStage        bool            `json:"pauseStage"`
}

func (o *Orchestrator) result(w http.ResponseWriter, r *http.Request) {
	body, ok := o.readBody(w, r)
	if !ok {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.expire()
	ws, known := o.workers[r.PathValue("id")]
	if !known {
		notAssigned(w)
		return
	}
	t, found := o.tasks[r.PathValue("task")]
	if !found || t.state != stateAssigned || t.workerID != ws.id {
		notAssigned(w)
		return
	}
	var req resultRequest
	if err := json.Unmarshal(body, &req); err != nil {
		invalid(w, "decode body: %v", err)
		return
	}
	res, msg := o.validResult(t, req)
	if msg != "" {
		invalid(w, "%s", msg)
		return
	}
	res.WorkerID, res.TaskID, res.TaskName = ws.id, t.ID, t.Name
	o.results = append(o.results, res)
	o.settle(t, req)
	if ws.single {
		o.removeWorker(ws.id, false)
	}
	o.notify()
	w.WriteHeader(http.StatusNoContent)
}

// validResult applies the field rules of the result route and builds the recorded Result.
// It returns a message when the request is invalid. Callers hold o.mu.
func (o *Orchestrator) validResult(t *taskState, req resultRequest) (Result, string) {
	res := Result{
		Status: req.Status, Output: req.Output, OutputRef: req.OutputRef, Retryable: req.Retryable,
		RetryAfterSeconds: req.RetryAfterSeconds, CountAttempt: req.CountAttempt, PauseStage: req.PauseStage,
	}
	if req.Error != nil {
		res.Error = req.Error.Message
	}
	if req.OutputRef != "" {
		switch {
		case req.OutputRef != "tasks/"+t.ID+"/output":
			return res, "outputRef does not belong to this task"
		case len(req.Output) > 0:
			return res, "output and outputRef are mutually exclusive"
		}
		res.Output = o.payloads[req.OutputRef]
	}
	switch req.Status {
	case "succeeded":
		if len(res.Output) == 0 {
			res.Output = json.RawMessage("null")
		}
	case "failed":
		if res.Error == "" {
			return res, "failed requires error.message"
		}
	case "retry":
		if req.RetryAfterSeconds != nil && (*req.RetryAfterSeconds < 0 || *req.RetryAfterSeconds > 86400) {
			return res, "retryAfterSeconds must be between 0 and 86400"
		}
		if res.Error == "" {
			res.Error = "retry requested"
		}
	default:
		return res, "status must be succeeded, failed or retry"
	}
	return res, ""
}

// settle moves the task to the state its accepted result implies. Callers hold o.mu.
func (o *Orchestrator) settle(t *taskState, req resultRequest) {
	t.workerID = ""
	requeue := func(after int) {
		t.state = stateQueued
		t.notBefore = time.Now().Add(time.Duration(after) * time.Second)
	}
	message := ""
	if req.Error != nil {
		message = req.Error.Message
	}
	switch req.Status {
	case "succeeded":
		t.state = stateSucceeded
	case "failed":
		retryable := req.Retryable == nil || *req.Retryable
		if retryable && t.attempt < t.MaxAttempts {
			requeue(0)
			return
		}
		t.state, t.errMessage = stateFailed, message
	case "retry":
		after := 0
		if req.RetryAfterSeconds != nil {
			after = *req.RetryAfterSeconds
		}
		counted := req.CountAttempt == nil || *req.CountAttempt
		switch {
		case !counted:
			t.attempt--
			requeue(after)
		case t.attempt < t.MaxAttempts:
			requeue(after)
		default:
			t.state, t.errMessage = stateFailed, message
		}
	}
}

func (o *Orchestrator) drain(w http.ResponseWriter, r *http.Request) {
	o.mu.Lock()
	defer o.mu.Unlock()
	ws, known := o.workers[r.PathValue("id")]
	if !known {
		workerNotFound(w)
		return
	}
	ws.draining = true
	o.notify()
	w.WriteHeader(http.StatusNoContent)
}

// assignedTo returns the task when it is assigned to the worker; otherwise it answers the error.
// Callers hold o.mu.
func (o *Orchestrator) assignedTo(w http.ResponseWriter, r *http.Request) (*taskState, bool) {
	ws, known := o.workers[r.PathValue("id")]
	if !known {
		workerNotFound(w)
		return nil, false
	}
	t, found := o.tasks[r.PathValue("task")]
	if !found || t.state != stateAssigned || t.workerID != ws.id {
		notAssigned(w)
		return nil, false
	}
	return t, true
}

func (o *Orchestrator) input(w http.ResponseWriter, r *http.Request) {
	o.mu.Lock()
	defer o.mu.Unlock()
	t, ok := o.assignedTo(w, r)
	if !ok {
		return
	}
	if !t.inputRef {
		writeError(w, http.StatusNotFound, "payload_not_found", "task input is not stored by reference")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", fmt.Sprint(len(t.input)))
	_, _ = w.Write(t.input)
}

func (o *Orchestrator) output(w http.ResponseWriter, r *http.Request) {
	o.mu.Lock()
	defer o.mu.Unlock()
	t, ok := o.assignedTo(w, r)
	if !ok {
		return
	}
	switch {
	case r.ContentLength < 0:
		invalid(w, "Content-Length is required")
		return
	case o.cfg.maxPayload == 0, r.ContentLength > o.cfg.maxPayload:
		writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "output too large")
		return
	}
	data, err := io.ReadAll(r.Body)
	if err != nil {
		invalid(w, "read body: %v", err)
		return
	}
	ref := "tasks/" + t.ID + "/output"
	o.payloads[ref] = data
	writeJSON(w, http.StatusCreated, map[string]string{"outputRef": ref})
}

func (o *Orchestrator) deregister(w http.ResponseWriter, r *http.Request) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if _, known := o.workers[r.PathValue("id")]; known {
		o.removeWorker(r.PathValue("id"), false)
		o.notify()
	}
	w.WriteHeader(http.StatusNoContent)
}

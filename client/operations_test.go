package client_test

import (
	"errors"
	"net/http"
	"net/url"
	"testing"

	cello "github.com/cellodotdev/cello-sdk-go"
	"github.com/cellodotdev/cello-sdk-go/client"
)

// serveBody returns a client whose orchestrator answers every request with status and body.
func serveBody(t *testing.T, status int, body string) (*client.Client, *recorder) {
	t.Helper()
	var rec recorder
	c := newClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.record(r)
		respond(w, status, body)
	}))
	return c, &rec
}

// only returns the one request the server saw.
func only(t *testing.T, rec *recorder) seen {
	t.Helper()
	reqs := rec.requests()
	if len(reqs) != 1 {
		t.Fatalf("server saw %d requests, want 1", len(reqs))
	}
	return reqs[0]
}

func wantRequest(t *testing.T, got seen, method, path string, query url.Values) {
	t.Helper()
	if got.method != method || got.path != path {
		t.Fatalf("request = %s %s, want %s %s", got.method, got.path, method, path)
	}
	if got.query.Encode() != query.Encode() {
		t.Fatalf("query = %v, want %v", got.query, query)
	}
}

func TestGetPipeline(t *testing.T) {
	c, rec := serveBody(t, http.StatusOK, `{"namespace":"cello-dev","name":"product-discovery","generation":2,"stageCount":2,
		"observedAt":"2026-12-05T11:00:00Z","schedule":"*/3 * * * *","nextRunAt":"2026-12-05T12:03:00Z","suspended":false,
		"accepted":{"status":"True","reason":"Recorded","message":"pipeline recorded"},
		"stages":[{"name":"fetch","image":"x:1","command":["fetch"]},{"name":"each","image":"x:1","fanOut":"PerItem"}],
		"recentRuns":[`+runJSON(client.RunSucceeded)+`]}`)
	got, err := c.GetPipeline(t.Context(), "cello dev", "product-discovery")
	if err != nil {
		t.Fatalf("GetPipeline: %v", err)
	}
	wantRequest(t, only(t, rec), http.MethodGet, "/v1/pipelines/cello%20dev/product-discovery", url.Values{})
	if got.Name != "product-discovery" || got.Generation != 2 || got.Schedule != "*/3 * * * *" || got.NextRunAt.IsZero() ||
		got.Accepted.Reason != "Recorded" || len(got.Stages) != 2 || got.Stages[1].FanOut != "PerItem" ||
		len(got.RecentRuns) != 1 || got.RecentRuns[0].ID != runID {
		t.Fatalf("pipeline = %+v", got)
	}
}

func TestListQueues(t *testing.T) {
	tests := []struct {
		namespace string
		query     url.Values
	}{
		{"", url.Values{}},
		{"shop", url.Values{"namespace": {"shop"}}},
	}
	for _, tt := range tests {
		c, rec := serveBody(t, http.StatusOK, `{"queues":[{"taskName":"enrich","queued":3,"assigned":1,"oldestQueuedAgeSeconds":12.5,"workers":2,"capacity":4}]}`)
		got, err := c.ListQueues(t.Context(), tt.namespace)
		if err != nil {
			t.Fatalf("ListQueues: %v", err)
		}
		wantRequest(t, only(t, rec), http.MethodGet, "/v1/queues", tt.query)
		if len(got) != 1 || got[0] != (client.Queue{TaskName: "enrich", Queued: 3, Assigned: 1, OldestQueuedAgeSeconds: 12.5, Workers: 2, Capacity: 4}) {
			t.Fatalf("queues = %+v", got)
		}
	}
}

func TestListRunEvents(t *testing.T) {
	c, rec := serveBody(t, http.StatusOK, `{"events":[{"seq":12,"type":"run_started","at":"2026-12-05T12:00:00Z","detail":{"trigger":"api"}},
		{"seq":13,"type":"from_the_future","at":"2026-12-05T12:00:01Z","detail":{}}],"nextAfter":13}`)
	page, err := c.ListRunEvents(t.Context(), runID, client.ListRunEventsOptions{After: 11, Limit: 2})
	if err != nil {
		t.Fatalf("ListRunEvents: %v", err)
	}
	wantRequest(t, only(t, rec), http.MethodGet, "/v1/runs/"+runID+"/events", url.Values{"after": {"11"}, "limit": {"2"}})
	if page.NextAfter != 13 || len(page.Events) != 2 || page.Events[0].Type != client.EventRunStarted ||
		page.Events[0].Seq != 12 || page.Events[0].Detail["trigger"] != "api" || page.Events[1].Type != "from_the_future" {
		t.Fatalf("page = %+v", page)
	}
}

func TestListRunEventsWithoutOptionsSendsNoQuery(t *testing.T) {
	c, rec := serveBody(t, http.StatusOK, `{"events":[]}`)
	page, err := c.ListRunEvents(t.Context(), runID, client.ListRunEventsOptions{})
	if err != nil {
		t.Fatalf("ListRunEvents: %v", err)
	}
	wantRequest(t, only(t, rec), http.MethodGet, "/v1/runs/"+runID+"/events", url.Values{})
	if page.NextAfter != 0 {
		t.Fatalf("NextAfter = %d, want 0 on the last page", page.NextAfter)
	}
}

func TestListRunTasks(t *testing.T) {
	c, rec := serveBody(t, http.StatusOK, `{"tasks":[{"id":"t1","name":"fetch-template","stageIndex":0,"batchIndex":0,"state":"failed","attempt":1,
		"workerId":"w1","assignedAt":"2026-12-05T12:00:00Z","finishedAt":"2026-12-05T12:00:01Z","error":{"message":"template not found"}}],"nextCursor":"c2"}`)
	page, err := c.ListRunTasks(t.Context(), runID, client.ListRunTasksOptions{StageIndex: new(0), State: client.TaskFailed, Limit: 10, Cursor: "c1"})
	if err != nil {
		t.Fatalf("ListRunTasks: %v", err)
	}
	wantRequest(t, only(t, rec), http.MethodGet, "/v1/runs/"+runID+"/tasks",
		url.Values{"stageIndex": {"0"}, "state": {"failed"}, "limit": {"10"}, "cursor": {"c1"}})
	if page.NextCursor != "c2" || len(page.Tasks) != 1 || page.Tasks[0].State != client.TaskFailed ||
		page.Tasks[0].Error == nil || page.Tasks[0].Error.Message != "template not found" || page.Tasks[0].FinishedAt.IsZero() {
		t.Fatalf("page = %+v", page)
	}
}

func TestRetryRun(t *testing.T) {
	c, rec := serveBody(t, http.StatusOK, runJSON(client.RunRunning))
	run, err := c.RetryRun(t.Context(), runID)
	if err != nil {
		t.Fatalf("RetryRun: %v", err)
	}
	wantRequest(t, only(t, rec), http.MethodPost, "/v1/runs/"+runID+"/retry", url.Values{})
	if run.State != client.RunRunning {
		t.Fatalf("state = %s, want running", run.State)
	}
}

func TestRetryRunOfRunThatHasNotFailedIsAConflict(t *testing.T) {
	c, _ := serveBody(t, http.StatusConflict, errJSON("run_not_failed", "only failed runs can be retried"))
	if _, err := c.RetryRun(t.Context(), runID); !errors.Is(err, cello.ErrConflict) {
		t.Fatalf("RetryRun error = %v, want ErrConflict", err)
	}
}

func TestListAuditRecords(t *testing.T) {
	c, rec := serveBody(t, http.StatusOK, `{"records":[{"id":7,"at":"2026-12-05T12:00:00Z","principal":"system:serviceaccount:shop:api",
		"method":"POST","route":"/v1/pipelines/{namespace}/{name}/runs","status":201,"namespace":"shop","pipeline":"checkout","runId":"`+runID+`","sourceAddress":"10.0.0.1"}],"nextCursor":"n"}`)
	page, err := c.ListAuditRecords(t.Context(), client.ListAuditRecordsOptions{Namespace: "shop", Limit: 5, Cursor: "c"})
	if err != nil {
		t.Fatalf("ListAuditRecords: %v", err)
	}
	wantRequest(t, only(t, rec), http.MethodGet, "/v1/audit", url.Values{"namespace": {"shop"}, "limit": {"5"}, "cursor": {"c"}})
	if page.NextCursor != "n" || len(page.Records) != 1 {
		t.Fatalf("page = %+v", page)
	}
	if r := page.Records[0]; r.ID != 7 || r.Status != 201 || r.RunID != runID || r.WorkerID != "" || r.SourceAddress != "10.0.0.1" || r.Route == "" {
		t.Fatalf("record = %+v", r)
	}
}

func TestEnqueueTask(t *testing.T) {
	c, rec := serveBody(t, http.StatusCreated, `{"id":"t1","name":"echo","state":"queued","attempt":0,"maxAttempts":3,"priority":0,"createdAt":"2026-12-05T12:00:00Z"}`)
	task, err := c.EnqueueTask(t.Context(), "echo", map[string]int{"n": 1})
	if err != nil {
		t.Fatalf("EnqueueTask: %v", err)
	}
	req := only(t, rec)
	wantRequest(t, req, http.MethodPost, "/v1/tasks", url.Values{})
	if req.body != `{"name":"echo","input":{"n":1}}` {
		t.Fatalf("body = %s", req.body)
	}
	if task.ID != "t1" || task.State != client.TaskQueued || task.MaxAttempts != 3 || task.Input != nil {
		t.Fatalf("task = %+v", task)
	}
}

func TestEnqueueTaskWithoutInputSendsNone(t *testing.T) {
	c, rec := serveBody(t, http.StatusCreated, `{"id":"t1","name":"echo","state":"queued","attempt":0,"maxAttempts":1,"priority":0,"createdAt":"2026-12-05T12:00:00Z"}`)
	if _, err := c.EnqueueTask(t.Context(), "echo", nil); err != nil {
		t.Fatalf("EnqueueTask: %v", err)
	}
	if body := only(t, rec).body; body != `{"name":"echo"}` {
		t.Fatalf("body = %s, want no input", body)
	}
}

func TestEnqueueTaskDisabledIsNotFound(t *testing.T) {
	c, _ := serveBody(t, http.StatusNotFound, errJSON("not_found", "not found"))
	if _, err := c.EnqueueTask(t.Context(), "echo", nil); !errors.Is(err, cello.ErrNotFound) {
		t.Fatalf("EnqueueTask error = %v, want ErrNotFound", err)
	}
}

func TestGetTask(t *testing.T) {
	tests := []struct {
		name       string
		body       string
		wantInput  string // empty: nil
		wantOutput string
	}{
		{
			name: "without payloads",
			body: `{"id":"t1","name":"echo","state":"succeeded","attempt":1,"maxAttempts":1,"priority":0,"createdAt":"2026-12-05T12:00:00Z"}`,
		},
		{
			name:       "with payloads",
			body:       `{"id":"t1","name":"echo","state":"succeeded","attempt":1,"maxAttempts":1,"priority":0,"createdAt":"2026-12-05T12:00:00Z","input":{"a":1},"output":"ok"}`,
			wantInput:  `{"a":1}`,
			wantOutput: `"ok"`,
		},
		{
			name:      "explicit null input",
			body:      `{"id":"t1","name":"echo","state":"queued","attempt":0,"maxAttempts":1,"priority":0,"createdAt":"2026-12-05T12:00:00Z","input":null}`,
			wantInput: `null`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, rec := serveBody(t, http.StatusOK, tt.body)
			task, err := c.GetTask(t.Context(), "t1")
			if err != nil {
				t.Fatalf("GetTask: %v", err)
			}
			wantRequest(t, only(t, rec), http.MethodGet, "/v1/tasks/t1", url.Values{})
			if tt.wantInput == "" && task.Input != nil || tt.wantInput != "" && string(task.Input) != tt.wantInput {
				t.Fatalf("Input = %q, want %q", task.Input, tt.wantInput)
			}
			if tt.wantOutput == "" && task.Output != nil || tt.wantOutput != "" && string(task.Output) != tt.wantOutput {
				t.Fatalf("Output = %q, want %q", task.Output, tt.wantOutput)
			}
		})
	}
}

func TestListWorkers(t *testing.T) {
	c, rec := serveBody(t, http.StatusOK, `{"workers":[{"id":"w1","name":"pod-1","tasks":["echo"],"capacity":4,"activeTasks":1,"draining":false,
		"scope":{"namespace":"shop","pipeline":"checkout"},"protocolVersion":"1.1","available":true,"lifecycle":"long-running",
		"registeredAt":"2026-12-05T12:00:00Z","lastSeenAt":"2026-12-05T12:00:05Z"},
		{"id":"w2","name":"pod-2","tasks":["echo"],"capacity":1,"activeTasks":0,"draining":false,"protocolVersion":"1.0","available":true,"lifecycle":"single-task",
		"registeredAt":"2026-12-05T12:00:00Z","lastSeenAt":"2026-12-05T12:00:05Z"}]}`)
	got, err := c.ListWorkers(t.Context(), client.ListWorkersOptions{Namespace: "shop", TaskName: "echo", Lifecycle: "long-running", Available: new(false)})
	if err != nil {
		t.Fatalf("ListWorkers: %v", err)
	}
	wantRequest(t, only(t, rec), http.MethodGet, "/v1/workers",
		url.Values{"namespace": {"shop"}, "taskName": {"echo"}, "lifecycle": {"long-running"}, "available": {"false"}})
	if len(got) != 2 || got[0].Scope == nil || *got[0].Scope != (client.WorkerScope{Namespace: "shop", Pipeline: "checkout"}) ||
		got[1].Scope != nil || got[0].ActiveTasks != 1 || got[0].LastSeenAt.IsZero() {
		t.Fatalf("workers = %+v", got)
	}
}

func TestTriggerRunRejectsHeaderValuesThatCannotBeSent(t *testing.T) {
	tests := []struct {
		name string
		o    client.TriggerOptions
		want string
	}{
		{"idempotency key", client.TriggerOptions{IdempotencyKey: "a\nb"}, "client: trigger run: Idempotency-Key is not a valid header value"},
		{"concurrency key", client.TriggerOptions{ConcurrencyKey: "a\x00b"}, "client: trigger run: Concurrency-Key is not a valid header value"},
		{"traceparent", client.TriggerOptions{Traceparent: "a\rb"}, "client: trigger run: traceparent is not a valid header value"},
		{"tracestate", client.TriggerOptions{Tracestate: "a\x7fb"}, "client: trigger run: tracestate is not a valid header value"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, rec := serveBody(t, http.StatusCreated, runJSON(client.RunRunning))
			_, _, err := c.TriggerRun(t.Context(), "cello-dev", "customer-email", tt.o)
			if err == nil || err.Error() != tt.want {
				t.Fatalf("TriggerRun error = %v, want %q", err, tt.want)
			}
			if errors.Is(err, cello.ErrUnavailable) {
				t.Fatal("a bad header value must not look retryable")
			}
			if n := len(rec.requests()); n != 0 {
				t.Fatalf("server saw %d requests, want none", n)
			}
		})
	}
}

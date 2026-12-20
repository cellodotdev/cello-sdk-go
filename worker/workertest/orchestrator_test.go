package workertest_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cellodotdev/cello-sdk-go/worker"
	"github.com/cellodotdev/cello-sdk-go/worker/workertest"
)

// call sends one POST request to the fake and returns the status and decoded JSON body.
func call(t *testing.T, o *workertest.Orchestrator, path, body string) (int, map[string]any) {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	o.ServeHTTP(rec, req)
	var out map[string]any
	if rec.Body.Len() > 0 {
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("POST %s: body %q is not JSON: %v", path, rec.Body.String(), err)
		}
	}
	return rec.Code, out
}

func TestRegisterFieldRules(t *testing.T) {
	tests := []struct {
		name string
		body string
		want int
		text string
	}{
		{"minimal", `{"name":"w","tasks":["a"]}`, 201, ""},
		{"capacity 1024", `{"name":"w","tasks":["a"],"capacity":1024}`, 201, ""},
		{"name required", `{"tasks":["a"]}`, 400, "name"},
		{"tasks required", `{"name":"w"}`, 400, "tasks"},
		{"too many tasks", `{"name":"w","tasks":[` + strings.TrimSuffix(strings.Repeat(`"a",`, 65), ",") + `]}`, 400, "tasks"},
		{"capacity 0", `{"name":"w","tasks":["a"],"capacity":0}`, 400, "capacity"},
		{"capacity 1025", `{"name":"w","tasks":["a"],"capacity":1025}`, 400, "capacity"},
		{"bad task name", `{"name":"w","tasks":["Bad_Name"]}`, 400, "tasks"},
		{"duplicate task", `{"name":"w","tasks":["a","a"]}`, 400, "tasks"},
		{"bad lifecycle", `{"name":"w","tasks":["a"],"lifecycle":"forever"}`, 400, "lifecycle"},
		{"single-task capacity 2", `{"name":"w","tasks":["a"],"lifecycle":"single-task","capacity":2}`, 400, "capacity 1"},
		{"single-task capacity 1", `{"name":"w","tasks":["a"],"lifecycle":"single-task"}`, 201, ""},
		{"no supported version", `{"name":"w","tasks":["a"],"protocolVersions":["2.0"]}`, 400, "protocolVersions offers no supported version"},
		{"scope", `{"name":"w","tasks":["a"],"scope":{"namespace":"shop","pipeline":"checkout"}}`, 201, ""},
		{"null scope", `{"name":"w","tasks":["a"],"scope":null}`, 201, ""},
		{"scope without pipeline", `{"name":"w","tasks":["a"],"scope":{"namespace":"shop"}}`, 400, "scope needs namespace and pipeline"},
		{"scope without namespace", `{"name":"w","tasks":["a"],"scope":{"pipeline":"checkout"}}`, 400, "scope needs namespace and pipeline"},
		{"scope namespace not a label", `{"name":"w","tasks":["a"],"scope":{"namespace":"Shop","pipeline":"checkout"}}`, 400, "scope.namespace must be a DNS-1123 label"},
		{"scope pipeline not a subdomain", `{"name":"w","tasks":["a"],"scope":{"namespace":"shop","pipeline":"bad_name"}}`, 400, "scope.pipeline must be a DNS-1123 subdomain"},
		{"empty versions", `{"name":"w","tasks":["a"],"protocolVersions":[]}`, 400, "protocolVersions"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			status, body := call(t, workertest.NewOrchestrator(), "/v1/workers", tt.body)
			if status != tt.want {
				t.Fatalf("status = %d (%v), want %d", status, body, tt.want)
			}
			if tt.want == 400 && (body["code"] != "invalid_request" || !strings.Contains(body["error"].(string), tt.text)) {
				t.Fatalf("body = %v, want invalid_request mentioning %q", body, tt.text)
			}
		})
	}
}

func TestVersionNegotiation(t *testing.T) {
	tests := []struct {
		name        string
		opts        []workertest.Option
		versions    string
		wantVersion any
		wantCount   int
	}{
		{"1.1 offered to a 1.1 orchestrator", nil, `["1.0","1.1"]`, "1.1", 9},
		{"1.0 only offered", nil, `["1.0"]`, "1.0", 0},
		{"no list means 1.0", nil, ``, "1.0", 0},
		{"unknown versions are ignored", nil, `["1.0","1.1","3.0"]`, "1.1", 9},
		{"1.0 orchestrator", []workertest.Option{workertest.WithProtocolVersion("1.0")}, `["1.0","1.1"]`, "1.0", 0},
		{"no negotiation", []workertest.Option{workertest.WithProtocolVersion("")}, `["1.0","1.1"]`, nil, -1},
		{"features turned off", []workertest.Option{workertest.WithFeatures()}, `["1.0","1.1"]`, "1.1", 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body := `{"name":"w","tasks":["a"]`
			if tt.versions != "" {
				body += `,"protocolVersions":` + tt.versions
			}
			status, resp := call(t, workertest.NewOrchestrator(tt.opts...), "/v1/workers", body+`}`)
			if status != 201 || resp["protocolVersion"] != tt.wantVersion {
				t.Fatalf("status %d, protocolVersion %v, want 201 and %v", status, resp["protocolVersion"], tt.wantVersion)
			}
			features, present := resp["features"].([]any)
			if tt.wantCount < 0 {
				if present {
					t.Fatalf("features = %v, want none in the response", features)
				}
				return
			}
			if len(features) != tt.wantCount {
				t.Fatalf("features = %v, want %d", features, tt.wantCount)
			}
		})
	}
}

func TestHeartbeatAnswersByVersion(t *testing.T) {
	for _, tt := range []struct {
		version  string
		versions string
		want     int
	}{{"1.1", `["1.0","1.1"]`, http.StatusOK}, {"1.0", `["1.0"]`, http.StatusNoContent}} {
		o := workertest.NewOrchestrator()
		_, reg := call(t, o, "/v1/workers", `{"name":"w","tasks":["a"],"protocolVersions":`+tt.versions+`}`)
		id := reg["workerId"].(string)
		unknown := "00000000-0000-4000-8000-0000000000ff"
		status, body := call(t, o, "/v1/workers/"+id+"/heartbeat", `{"activeTaskIds":["`+unknown+`"]}`)
		if status != tt.want {
			t.Fatalf("version %s: heartbeat status = %d, want %d", tt.version, status, tt.want)
		}
		if tt.want == http.StatusOK && len(body["stopTaskIds"].([]any)) != 1 {
			t.Fatalf("stopTaskIds = %v, want the unknown id listed", body["stopTaskIds"])
		}
	}
	o := workertest.NewOrchestrator()
	if status, body := call(t, o, "/v1/workers/00000000-0000-4000-8000-0000000000aa/heartbeat", `{"activeTaskIds":[]}`); status != 404 || body["code"] != "worker_not_found" {
		t.Fatalf("heartbeat of an unknown worker = %d %v, want 404 worker_not_found", status, body)
	}
	_, reg := call(t, o, "/v1/workers", `{"name":"w","tasks":["a"]}`)
	if status, body := call(t, o, "/v1/workers/"+reg["workerId"].(string)+"/heartbeat", `{}`); status != 400 {
		t.Fatalf("heartbeat without activeTaskIds = %d %v, want 400", status, body)
	}
}

func TestPollAssignsByCapacityAndHoldsWhenEmpty(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := workertest.NewOrchestrator(workertest.WithTimings(1, 30, 2))
		_, reg := call(t, o, "/v1/workers", `{"name":"w","tasks":["a"],"capacity":2}`)
		poll := "/v1/workers/" + reg["workerId"].(string) + "/poll"
		for range 3 {
			o.Enqueue(workertest.Task{Name: "a"})
		}
		o.Enqueue(workertest.Task{Name: "other"}) // not registered by this worker

		_, body := call(t, o, poll, "")
		if got := len(body["tasks"].([]any)); got != 2 {
			t.Fatalf("first poll assigned %d tasks, want 2 (the capacity)", got)
		}
		start := time.Now()
		_, body = call(t, o, poll, "")
		if got := len(body["tasks"].([]any)); got != 0 || time.Since(start) != 2*time.Second {
			t.Fatalf("second poll returned %d tasks after %v, want none after the 2 s hold: the worker is full", got, time.Since(start))
		}
	})
}

func TestResultRules(t *testing.T) {
	o := workertest.NewOrchestrator()
	_, reg := call(t, o, "/v1/workers", `{"name":"w","tasks":["a"],"capacity":8}`)
	worker := reg["workerId"].(string)
	var ids []string
	for range 6 {
		ids = append(ids, o.Enqueue(workertest.Task{Name: "a"}))
	}
	call(t, o, "/v1/workers/"+worker+"/poll", "")
	result := func(id, body string) int {
		status, _ := call(t, o, "/v1/workers/"+worker+"/tasks/"+id+"/result", body)
		return status
	}
	tests := []struct {
		name string
		body string
		want int
	}{
		{"succeeded without output", `{"status":"succeeded"}`, 204},
		{"failed needs a message", `{"status":"failed"}`, 400},
		{"unknown status", `{"status":"done"}`, 400},
		{"retry after out of range", `{"status":"retry","retryAfterSeconds":86401}`, 400},
		{"outputRef of another task", `{"status":"succeeded","outputRef":"tasks/other/output"}`, 400},
		{"retry with defaults", `{"status":"retry"}`, 204},
	}
	for i, tt := range tests {
		if got := result(ids[i], tt.body); got != tt.want {
			t.Errorf("%s: status = %d, want %d", tt.name, got, tt.want)
		}
	}
	if got := result(ids[0], `{"status":"succeeded"}`); got != http.StatusConflict {
		t.Errorf("second result for a finished task = %d, want 409", got)
	}
	if got := result("not-a-uuid", `{"status":"succeeded"}`); got != http.StatusConflict {
		t.Errorf("result for an unknown task = %d, want 409", got)
	}
	if res := o.Results(); len(res) != 2 || res[0].Output == nil || string(res[0].Output) != "null" || res[1].Error != "retry requested" {
		t.Errorf("recorded results = %+v, want the two accepted ones with their defaults", res)
	}
}

func TestRegistrationRecordsScope(t *testing.T) {
	o := workertest.NewOrchestrator()
	call(t, o, "/v1/workers", `{"name":"a","tasks":["a"],"scope":{"namespace":"shop","pipeline":"checkout"}}`)
	call(t, o, "/v1/workers", `{"name":"b","tasks":["a"]}`)
	regs := o.Registrations()
	if len(regs) != 2 {
		t.Fatalf("registrations = %d, want 2", len(regs))
	}
	if want := (worker.Scope{Namespace: "shop", Pipeline: "checkout"}); regs[0].Scope == nil || *regs[0].Scope != want {
		t.Fatalf("scope of the first registration = %v, want %+v", regs[0].Scope, want)
	}
	if regs[1].Scope != nil {
		t.Fatalf("scope of the unscoped registration = %v, want nil", regs[1].Scope)
	}
}

func TestRegisterAdvertisesQueueScope(t *testing.T) {
	_, body := call(t, workertest.NewOrchestrator(), "/v1/workers", `{"name":"w","tasks":["a"],"protocolVersions":["1.0","1.1"]}`)
	for _, f := range body["features"].([]any) {
		if f == "queue-scope" {
			return
		}
	}
	t.Fatalf("features = %v, want queue-scope among them", body["features"])
}

func TestInjectedFailureBodies(t *testing.T) {
	tests := []struct {
		name       string
		path       string
		status     int
		code, text string
		retryAfter string
	}{
		{"unauthenticated", "/v1/workers", 401, "unauthenticated", "unauthenticated", ""},
		{"rate limited", "/v1/workers", 429, "rate_limited", "rate limited", "1"},
		{"poll while shutting down", "/v1/workers/x/poll", 503, "shutting_down", "shutting down", "1"},
		{"unavailable", "/v1/workers", 503, "unavailable", "unavailable", "5"},
		{"unavailable heartbeat", "/v1/workers/x/heartbeat", 503, "unavailable", "unavailable", "5"},
		{"internal", "/v1/workers", 500, "internal", "internal error", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := workertest.NewOrchestrator()
			o.FailNext(http.MethodPost, tt.path, 1, tt.status)
			rec := httptest.NewRecorder()
			o.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, tt.path, strings.NewReader("{}")))
			var body map[string]string
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if rec.Code != tt.status || body["code"] != tt.code || body["error"] != tt.text {
				t.Fatalf("answer = %d %v, want %d %s/%s", rec.Code, body, tt.status, tt.code, tt.text)
			}
			if got := rec.Header().Get("Retry-After"); got != tt.retryAfter {
				t.Fatalf("Retry-After = %q, want %q", got, tt.retryAfter)
			}
		})
	}
}

func TestFailNextRetryAfter(t *testing.T) {
	tests := []struct {
		name    string
		seconds int
		want    string
	}{
		{"chosen", 7, "7"},
		{"none", -1, ""},
		{"default", 0, "5"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := workertest.NewOrchestrator()
			o.FailNextRetryAfter(http.MethodPost, "/v1/workers", 1, 503, tt.seconds)
			rec := httptest.NewRecorder()
			o.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/workers", strings.NewReader("{}")))
			if got := rec.Header().Get("Retry-After"); got != tt.want {
				t.Fatalf("Retry-After = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestEnqueueInputByReferenceAndPriority(t *testing.T) {
	o := workertest.NewOrchestrator(workertest.WithPayloadLimits(1<<20, 1<<20))
	_, reg := call(t, o, "/v1/workers", `{"name":"w","tasks":["a"]}`)
	o.Enqueue(workertest.Task{Name: "a", Input: map[string]int{"n": 1}, InputByReference: true, Priority: 7})
	_, body := call(t, o, "/v1/workers/"+reg["workerId"].(string)+"/poll", "")
	task := body["tasks"].([]any)[0].(map[string]any)
	if task["inputRef"] == nil || task["inputRef"] == "" {
		t.Fatalf("task = %v, want an inputRef for a small input", task)
	}
	if task["priority"] != float64(7) {
		t.Fatalf("priority = %v, want 7", task["priority"])
	}
}

func TestEnqueueInputByReferenceNeedsPayloadLimits(t *testing.T) {
	defer func() {
		want := `workertest: task "a": InputByReference needs WithPayloadLimits with maxPayload above 0`
		if r := recover(); r != want {
			t.Fatalf("panic = %v, want %q", r, want)
		}
	}()
	workertest.NewOrchestrator().Enqueue(workertest.Task{Name: "a", InputByReference: true})
}

func TestResultOutcomePredicates(t *testing.T) {
	tests := []struct {
		name               string
		r                  workertest.Result
		retry, rateLimited bool
	}{
		{"succeeded", workertest.Result{Status: "succeeded"}, false, false},
		{"retry", workertest.Result{Status: "retry"}, true, false},
		{"rate limited", workertest.Result{Status: "retry", PauseStage: true}, true, true},
		{"failed with pause", workertest.Result{Status: "failed", PauseStage: true}, false, false},
	}
	for _, tt := range tests {
		if tt.r.RetryRequested() != tt.retry || tt.r.RateLimited() != tt.rateLimited {
			t.Errorf("%s: RetryRequested = %t, RateLimited = %t, want %t, %t", tt.name, tt.r.RetryRequested(), tt.r.RateLimited(), tt.retry, tt.rateLimited)
		}
	}
}

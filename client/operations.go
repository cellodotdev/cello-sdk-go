package client

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// operation is one route of the orchestrator API. id is the operationId of the OpenAPI document;
// contract_test.go compares this table with the pinned documents, so a route that the SDK
// misspells or that the API drops fails a test instead of a caller.
type operation struct {
	id, method, path string
}

var (
	opListPipelines    = operation{"listPipelines", http.MethodGet, "/v1/pipelines"}
	opGetPipeline      = operation{"getPipeline", http.MethodGet, "/v1/pipelines/{namespace}/{name}"}
	opTriggerRun       = operation{"triggerRun", http.MethodPost, "/v1/pipelines/{namespace}/{name}/runs"}
	opListQueues       = operation{"listQueues", http.MethodGet, "/v1/queues"}
	opListRuns         = operation{"listRuns", http.MethodGet, "/v1/runs"}
	opGetRun           = operation{"getRun", http.MethodGet, "/v1/runs/{runId}"}
	opListRunEvents    = operation{"listRunEvents", http.MethodGet, "/v1/runs/{runId}/events"}
	opListRunTasks     = operation{"listRunTasks", http.MethodGet, "/v1/runs/{runId}/tasks"}
	opCancelRun        = operation{"cancelRun", http.MethodPost, "/v1/runs/{runId}/cancel"}
	opRetryRun         = operation{"retryRun", http.MethodPost, "/v1/runs/{runId}/retry"}
	opListAuditRecords = operation{"listAuditRecords", http.MethodGet, "/v1/audit"}
	opEnqueueTask      = operation{"enqueueTask", http.MethodPost, "/v1/tasks"}
	opGetTask          = operation{"getTask", http.MethodGet, "/v1/tasks/{taskId}"}
	opListWorkers      = operation{"listWorkers", http.MethodGet, "/v1/workers"}
)

// operations lists every operation the client calls.
var operations = []operation{
	opListPipelines, opGetPipeline, opTriggerRun, opListQueues, opListRuns, opGetRun, opListRunEvents,
	opListRunTasks, opCancelRun, opRetryRun, opListAuditRecords, opEnqueueTask, opGetTask, opListWorkers,
}

// expand fills the {parameter} segments of the path in order. Each value is escaped, so a name
// cannot address another route. It panics when the number of values differs from the number of
// parameters: that is a bug in the SDK, not an input error.
func (op operation) expand(params ...string) string {
	segments := strings.Split(op.path, "/")
	next := 0
	for i, seg := range segments {
		if !strings.HasPrefix(seg, "{") {
			continue
		}
		if next < len(params) {
			segments[i] = url.PathEscape(params[next])
		}
		next++
	}
	if next != len(params) {
		panic(fmt.Sprintf("client: %s: wants %d path parameters", op.id, next))
	}
	return strings.Join(segments, "/")
}

// Package client calls the orchestrator API: it starts pipeline runs, waits for them, cancels and
// retries them, reads their events and tasks, and reads pipelines, queues, audit records, workers
// and bare tasks. Every operation of docs/protocol/orchestrator-v1.openapi.yaml in the cello
// repository is covered, and GET /v1/workers of worker-v1.openapi.yaml; a test compares the
// client's routes with both documents. Parameters and schemas follow them.
//
// Failed calls return a *cello.Error wrapped with the method name. Test them with errors.Is
// against cello.ErrNotFound, cello.ErrConflict, cello.ErrRateLimited and cello.ErrUnavailable. ErrUnavailable means no
// response or a 5xx: the call may succeed later, so it is the class to retry or to record as an
// enqueue failure. ErrRateLimited (429) is never retried here: wait for cello.Error.RetryAfter,
// the response's Retry-After, and call again. A 400 is not retryable because the request itself is wrong.
package client

// Package client calls the orchestrator API: it starts pipeline runs, waits for them, cancels
// them and lists runs and pipelines. Routes, parameters and schemas follow
// docs/protocol/orchestrator-v1.openapi.yaml in the cello repository.
//
// Failed calls return a *cello.Error wrapped with the method name. Test them with errors.Is
// against cello.ErrNotFound, cello.ErrConflict and cello.ErrUnavailable. ErrUnavailable means no
// response or a 5xx: the call may succeed later, so it is the class to retry or to record as an
// enqueue failure. A 400 is not retryable because the request itself is wrong.
package client

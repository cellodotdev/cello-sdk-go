package cello

import (
	"errors"
	"fmt"
	"net/http"
	"time"
)

// Error is a failed call to the orchestrator: either a non-2xx response or a
// transport failure.
type Error struct {
	Status  int    // HTTP status; 0 when no response was received
	Code    string // protocol code, e.g. "run_not_found"
	Message string // human text from the orchestrator
	Err     error  // transport error when Status is 0
	// RetryAfter is the response's Retry-After header in whole seconds: how long the orchestrator
	// asks callers to wait. Zero when the header is absent, zero, or not an integer number of seconds.
	RetryAfter time.Duration
}

// Error implements error.
func (e *Error) Error() string {
	if e.Status == 0 {
		return fmt.Sprintf("orchestrator unreachable: %v", e.Err)
	}
	if e.Code == "" {
		return fmt.Sprintf("orchestrator returned %d: %s", e.Status, e.Message)
	}
	return fmt.Sprintf("orchestrator returned %d %s: %s", e.Status, e.Code, e.Message)
}

// Unwrap returns the transport error.
func (e *Error) Unwrap() error { return e.Err }

// Is reports whether e belongs to the class target names. Sentinels classify
// by status: 401 is ErrUnauthorized, 403 ErrForbidden, 404 ErrNotFound, 409 ErrConflict and no
// response or a status of 500 and above ErrUnavailable.
func (e *Error) Is(target error) bool {
	switch target {
	case ErrNotFound:
		return e.Status == http.StatusNotFound
	case ErrConflict:
		return e.Status == http.StatusConflict
	case ErrUnauthorized:
		return e.Status == http.StatusUnauthorized
	case ErrForbidden:
		return e.Status == http.StatusForbidden
	case ErrRateLimited:
		return e.Status == http.StatusTooManyRequests
	case ErrUnavailable:
		return e.Status == 0 || e.Status >= http.StatusInternalServerError
	}
	return false
}

// Classes of orchestrator errors, for errors.Is. ErrUnavailable marks the errors
// worth retrying: the orchestrator could not be reached or failed. A rate limit (429) is not one
// of them: the caller decides whether to wait for Error.RetryAfter and try again.
var (
	ErrNotFound    = errors.New("cello: not found")
	ErrConflict    = errors.New("cello: conflict")
	ErrUnavailable = errors.New("cello: orchestrator unavailable")
	ErrRateLimited = errors.New("cello: rate limited")

	// ErrUnauthorized (401) and ErrForbidden (403) mean the credentials were missing, invalid or
	// not enough. They are never worth retrying with the same credentials.
	ErrUnauthorized = errors.New("cello: unauthorized")
	ErrForbidden    = errors.New("cello: forbidden")
)

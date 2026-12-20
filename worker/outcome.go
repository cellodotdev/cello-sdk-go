package worker

import "time"

// maxRetryAfter is the largest retryAfterSeconds the protocol accepts.
const maxRetryAfter = 24 * time.Hour

type nonRetryableError struct{ err error }

func (e nonRetryableError) Error() string { return e.err.Error() }
func (e nonRetryableError) Unwrap() error { return e.err }

// NonRetryable marks err as final: the task ends failed whatever the stage's retry policy. It
// returns nil for a nil err. Wrapping the result keeps the mark, because the runtime classifies
// with errors.As. Never put task input or output in err: its text is reported to the orchestrator
// and shown to whoever reads the run.
func NonRetryable(err error) error {
	if err == nil {
		return nil
	}
	return nonRetryableError{err: err}
}

// RetryError asks the orchestrator to deliver the task again instead of failing it. Its text is
// reported to the orchestrator: never put task input or output in Err.
type RetryError struct {
	After     time.Duration // wait this long before the next delivery; zero: use the stage's backoff
	Uncounted bool          // the delivery does not count as an attempt
	// PauseStage reports provider throttling: the orchestrator pauses the stage's queue when the
	// stage declares rateLimit.pause. A paused-stage retry never counts the delivery.
	PauseStage bool
	Err        error // why; may be nil
}

// Error returns the text of Err, or "retry requested".
func (e *RetryError) Error() string {
	if e.Err == nil {
		return "retry requested"
	}
	return e.Err.Error()
}

// Unwrap returns Err.
func (e *RetryError) Unwrap() error { return e.Err }

// Retry asks for another delivery after the given delay without using up an attempt: the task
// was not at fault, for example because a dependency was briefly unavailable. Never put task input
// or output in an error: its text is reported to the orchestrator.
func Retry(after time.Duration) error {
	return &RetryError{After: after, Uncounted: true}
}

// RateLimited reports that a provider throttled the task. The delivery does not count, the task is
// delivered again after the pause, and a stage that declares rateLimit.pause stops claiming tasks
// for the length of its own pause.
func RateLimited(pause time.Duration) error {
	return &RetryError{After: pause, Uncounted: true, PauseStage: true}
}

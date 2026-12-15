package worker

import (
	"context"
	"encoding/json"
	"fmt"
)

// Register binds fn to the task name as a typed handler: the task input is decoded into In and
// the returned Out is encoded as the task output. Unknown input fields are ignored, as the
// protocol requires of receivers.
//
// An input that does not decode into In fails the task non-retryably: delivering the same
// bytes again cannot succeed. An Out that cannot be encoded fails the task like any other error.
func Register[In, Out any](w *Worker, name string, fn func(ctx context.Context, in In) (Out, error), opts ...HandleOption) {
	w.Handle(name, func(ctx context.Context, t Task) (any, error) {
		var in In
		if err := json.Unmarshal(t.Input, &in); err != nil {
			return nil, NonRetryable(fmt.Errorf("decode input: %w", err))
		}
		return fn(ctx, in)
	}, opts...)
}

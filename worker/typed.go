package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
)

// Register binds fn to the task name as a typed handler: the task input is decoded into In and
// the returned Out is encoded as the task output. Unknown input fields are ignored, as the
// protocol requires of receivers.
//
// An input that does not decode into In fails the task non-retryably: delivering the same
// bytes again cannot succeed. The reported message names the task, the type and where decoding
// stopped, never the input, whose text a JSON error would repeat; the worker's log carries the
// full error. An Out that cannot be encoded fails the task like any other error.
func Register[In, Out any](w *Worker, name string, fn func(ctx context.Context, in In) (Out, error), opts ...HandleOption) {
	w.Handle(name, func(ctx context.Context, t Task) (any, error) {
		var in In
		if err := json.Unmarshal(t.Input, &in); err != nil {
			w.o.Logger.WarnContext(ctx, "input does not decode", "task_id", t.ID, "task_name", name, "error", err)
			return nil, NonRetryable(fmt.Errorf("task %s: input does not decode as %s: %s", name, reflect.TypeFor[In](), decodeDetail(err)))
		}
		return fn(ctx, in)
	}, opts...)
}

// decodeDetail describes a decode failure without quoting the input: the text, Value and Field of
// a json error can hold input bytes or map keys.
func decodeDetail(err error) string {
	var syntax *json.SyntaxError
	var typeErr *json.UnmarshalTypeError
	switch {
	case errors.As(err, &syntax):
		return fmt.Sprintf("syntax error at offset %d", syntax.Offset)
	case errors.As(err, &typeErr):
		return fmt.Sprintf("type error at offset %d: want %s", typeErr.Offset, typeErr.Type)
	}
	return fmt.Sprintf("decode error (%T)", err)
}

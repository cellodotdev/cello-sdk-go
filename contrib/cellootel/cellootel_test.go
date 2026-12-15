package cellootel_test

import (
	"context"
	"errors"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/cellodotdev/cello-sdk-go/contrib/cellootel"
	"github.com/cellodotdev/cello-sdk-go/worker"
)

const (
	traceID     = "0af7651916cd43dd8448eb211c80319c"
	parentSpan  = "b7ad6b7169203331"
	traceparent = "00-" + traceID + "-" + parentSpan + "-01"
)

func newProvider(t *testing.T) (*sdktrace.TracerProvider, *tracetest.SpanRecorder) {
	t.Helper()
	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	return tp, sr
}

func attrs(kvs []attribute.KeyValue) map[string]attribute.Value {
	m := map[string]attribute.Value{}
	for _, kv := range kvs {
		m[string(kv.Key)] = kv.Value
	}
	return m
}

func TestSpanIsChildOfTheTaskTraceparent(t *testing.T) {
	tp, sr := newProvider(t)
	task := worker.Task{
		ID: "t1", Name: "score", Attempt: 2, WorkerID: "w1", Traceparent: traceparent, Tracestate: "vendor=1",
		RunID: "run-1", Pipeline: "scoring", Stage: "score",
	}
	var inside trace.SpanContext
	out, err := cellootel.Interceptor(tp)(t.Context(), task, func(ctx context.Context, _ worker.Task) (any, error) {
		inside = trace.SpanContextFromContext(ctx)
		return "done", nil
	})
	if err != nil || out != "done" {
		t.Fatalf("Interceptor returned %v, %v, want the handler's result untouched", out, err)
	}

	spans := sr.Ended()
	if len(spans) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(spans))
	}
	span := spans[0]
	if span.Name() != "handle score" || span.SpanKind() != trace.SpanKindConsumer {
		t.Fatalf("span = %q kind %v, want %q consumer", span.Name(), span.SpanKind(), "handle score")
	}
	if got := span.SpanContext().TraceID().String(); got != traceID {
		t.Fatalf("trace id = %s, want the task's %s", got, traceID)
	}
	if got := span.Parent().SpanID().String(); got != parentSpan || !span.Parent().IsRemote() {
		t.Fatalf("parent span id = %s remote %v, want the task's %s", got, span.Parent().IsRemote(), parentSpan)
	}
	if span.SpanContext().TraceState().String() != "vendor=1" {
		t.Fatalf("trace state = %q, want the task's tracestate", span.SpanContext().TraceState())
	}
	if inside.SpanID() != span.SpanContext().SpanID() {
		t.Fatal("the handler context does not carry the handler span")
	}
	got := attrs(span.Attributes())
	for key, want := range map[string]string{
		"cello.task.id": "t1", "cello.task.name": "score", "cello.worker.id": "w1",
		"cello.run.id": "run-1", "cello.pipeline": "scoring", "cello.stage": "score",
	} {
		if got[key].AsString() != want {
			t.Errorf("attribute %s = %q, want %q", key, got[key].AsString(), want)
		}
	}
	if got["cello.task.attempt"].AsInt64() != 2 {
		t.Errorf("attribute cello.task.attempt = %d, want 2", got["cello.task.attempt"].AsInt64())
	}
}

func TestHandlerErrorIsRecorded(t *testing.T) {
	tp, sr := newProvider(t)
	boom := errors.New("boom")
	_, err := cellootel.Interceptor(tp)(t.Context(), worker.Task{Name: "score", Traceparent: traceparent},
		func(context.Context, worker.Task) (any, error) { return nil, boom })
	if !errors.Is(err, boom) {
		t.Fatalf("error = %v, want the handler's", err)
	}
	span := sr.Ended()[0]
	if span.Status().Code != codes.Error || span.Status().Description != "boom" {
		t.Fatalf("status = %+v, want Error with the message", span.Status())
	}
	if len(span.Events()) != 1 || span.Events()[0].Name != "exception" {
		t.Fatalf("events = %+v, want one exception event", span.Events())
	}
}

func TestTaskWithoutTraceparentStartsANewTrace(t *testing.T) {
	tp, sr := newProvider(t)
	_, _ = cellootel.Interceptor(tp)(t.Context(), worker.Task{Name: "score", Traceparent: "garbage"},
		func(context.Context, worker.Task) (any, error) { return nil, nil })
	span := sr.Ended()[0]
	if span.Parent().IsValid() || !span.SpanContext().TraceID().IsValid() {
		t.Fatalf("parent %v, trace id %v: want a root span with a fresh trace", span.Parent(), span.SpanContext().TraceID())
	}
	if _, ok := attrs(span.Attributes())["cello.run.id"]; ok {
		t.Fatal("a task outside a run carries run attributes")
	}
}

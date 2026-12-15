// Package cellootel traces cello worker handlers with OpenTelemetry. It is a separate module so
// that the SDK's core keeps no third-party dependency (docs/adr/0004-opentelemetry-adapter.md).
//
//	w, err := worker.New(worker.Options{
//		Interceptors: []worker.Interceptor{cellootel.Interceptor(otel.GetTracerProvider())},
//	})
package cellootel

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/cellodotdev/cello-sdk-go/worker"
)

const tracerName = "github.com/cellodotdev/cello-sdk-go/contrib/cellootel"

// Interceptor returns a worker.Interceptor that runs every handler inside a span named
// "handle <task name>" (kind consumer). The span continues the trace in the task's traceparent
// and tracestate: it is a child of the span of that delivery. A task without a valid
// traceparent starts a new trace. A handler error is recorded on the span and sets its status to
// Error.
//
// Span attributes: cello.task.id, cello.task.name, cello.task.attempt, cello.worker.id and, for
// tasks of a pipeline run, cello.run.id, cello.pipeline and cello.stage.
func Interceptor(tp trace.TracerProvider) worker.Interceptor {
	tracer := tp.Tracer(tracerName)
	return func(ctx context.Context, t worker.Task, next worker.Handler) (any, error) {
		ctx = propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{
			"traceparent": t.Traceparent,
			"tracestate":  t.Tracestate,
		})
		ctx, span := tracer.Start(ctx, "handle "+t.Name,
			trace.WithSpanKind(trace.SpanKindConsumer),
			trace.WithAttributes(attributes(t)...),
		)
		defer span.End()

		out, err := next(ctx, t)
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		return out, err
	}
}

func attributes(t worker.Task) []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		attribute.String("cello.task.id", t.ID),
		attribute.String("cello.task.name", t.Name),
		attribute.Int("cello.task.attempt", t.Attempt),
		attribute.String("cello.worker.id", t.WorkerID),
	}
	if t.RunID != "" {
		attrs = append(attrs,
			attribute.String("cello.run.id", t.RunID),
			attribute.String("cello.pipeline", t.Pipeline),
			attribute.String("cello.stage", t.Stage),
		)
	}
	return attrs
}

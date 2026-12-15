# 0004. OpenTelemetry adapter in a separate module

- Status: Accepted
- Date: 2026-12-06

## Context

Protocol 1.1 puts the W3C `traceparent` and `tracestate` of each delivery on the task. A worker that traces should continue from them, but the core module cannot import OpenTelemetry (ADR 0001).

## Decision

- The core exposes `Task.Traceparent` and `Task.Tracestate` and `worker.Interceptor`, a wrapper around the registered handler that sees the task and can change the handler context.
- `contrib/cellootel` is a nested module `github.com/cellodotdev/cello-sdk-go/contrib/cellootel` that requires `go.opentelemetry.io/otel`, `/trace` and `/sdk` (the last for its tests) at `v1.48.0`, the version of cello's `go.mod`, and the root module. `Interceptor(trace.TracerProvider)` extracts the trace context with `propagation.TraceContext`, starts a consumer span `handle <task name>` as a child of the delivery span and records handler errors.
- `.golangci.yml` has a depguard rule `cellootel` that allows only the standard library, the SDK and `go.opentelemetry.io/otel` in that directory.
- Tag `contrib/cellootel/vX.Y.Z` on the commit of each release.

## Consequences

- Tracing is opt-in per worker and adds no dependency to the core.
- The span is the child of the delivery's span, so a redelivery appears as a sibling in the run's trace.
- Cello does not export traces itself yet; until it does, the spans hang under the trace id the run carries.

# 0003. Prometheus adapter in a separate module

- Status: Accepted
- Date: 2026-12-06

## Context

Workers run in services that already expose Prometheus metrics. The core module must stay free of third-party dependencies (ADR 0001), so it cannot import the Prometheus client. It needs a way to hand task events to whatever metrics system the service uses.

## Decision

- The core defines `worker.Metrics` (`TaskStarted`, `TaskFinished`) with a no-op default.
- `contrib/celloprom` is a nested module `github.com/cellodotdev/cello-sdk-go/contrib/celloprom` that requires `github.com/prometheus/client_golang v1.24.0` (the version cello's `go.mod` pins) and the root module. Its `New(prometheus.Registerer)` registers `cello_worker_task_results_total{task_name,status}`, `cello_worker_task_duration_seconds{task_name,status}` and `cello_worker_tasks_in_flight{task_name}`.
- `.golangci.yml` has a depguard rule `celloprom` that allows only the standard library, the SDK and `github.com/prometheus/client_golang` in that directory.
- Tag `contrib/celloprom/vX.Y.Z` on the commit of each release; its `go.mod` must require the root module at `vX.Y.Z`.

## Consequences

- Consumers who do not use Prometheus never see the dependency.
- The adapter is released and versioned separately and can follow client_golang without a core release.
- Labels are bounded by task names and four statuses, so cardinality does not grow with traffic.

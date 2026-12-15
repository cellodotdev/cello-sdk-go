# 0002. One registration per limited task

- Status: Accepted
- Date: 2026-12-06

## Context

Services run several task names in one process and want a different concurrency for each: eight stages in one worker, four of them for one expensive task. Worker protocol 1.1 has one `capacity` per registration (1 to 1024), checked by the orchestrator at claim time as `capacity - assigned`. It has no field for a per-task capacity, and the SDK does not redefine the protocol (ADR 0001).

## Decision

- `Options.Capacity` (overridden by `CELLO_WORKER_CAPACITY`, which orchestrator-managed Deployments inject) is the capacity of the shared registration. It lists every task name registered without a limit.
- `Limit(n)` gives a task name a registration of its own with `capacity: n` and `tasks: [name]`. Each registration (a pool) registers, heartbeats, polls, re-registers and drains on its own, under the same worker name. More than 64 names in the shared pool is an error, because a registration lists at most 64.
- A process runs at most `Capacity + sum(limits)` tasks at once. Across the cluster that is `replicas × (Capacity + sum(limits))`, capped per stage by the stage's `maxParallel`.
- A worker with limits is several workers in `GET /v1/workers`. The conformance worker registers exactly once, so it uses no limit.

## Consequences

- The limit is enforced by the orchestrator, not by a semaphore in the SDK: a task the worker has no slot for is never assigned to it, so it cannot sit in the worker's memory while a lost delivery clock runs.
- A future protocol field for per-task capacity would let the pools collapse into one registration without changing `Limit`.
- The `single-task` lifecycle needs capacity 1 and a single registration, so it rejects `Limit`.

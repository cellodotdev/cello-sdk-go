# Changelog

All notable changes to this module are recorded here, following [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and [Semantic Versioning](https://semver.org/). The nested modules `contrib/celloprom` and `contrib/cellootel` are tagged with the same version as the root module.

## [Unreleased]

## [0.5.0] - 2026-12-20

### Added

- Examples: `examples/single-task` (a Job worker and its exit codes), `examples/trigger` (start a run and wait for it) and a `shout` pipeline with a Job-mode worker in `examples/pipelines`.
- `client` covers every operation of the orchestrator API: `GetPipeline`, `ListQueues`, `ListRunEvents`, `ListRunTasks`, `RetryRun`, `ListAuditRecords`, `EnqueueTask`, `GetTask` and `ListWorkers`, with their types. A test compares the client's routes with the OpenAPI documents pinned from cello in `test/contract`; `scripts/pin-cello.sh` pins and checks them.
- `pipeline.Worker` covers the whole worker block of the Pipeline CRD: `Mode` (`pipeline.Deployment` or `pipeline.Job`), `Resources`, `ServiceAccountName`, `NodeSelector`, `Tolerations`, `TerminationGracePeriodSeconds`, `PodLabels`, `PodAnnotations`, `PodSecurityContext` and `SecurityContext`, with hand-written mirrors of the core/v1 types, plus `EnvVarSource.FileKeyRef`, `FieldRef.APIVersion` and `ResourceFieldRef.ContainerName`. `Validate` checks the mode rules (replicas, capacity and `maxParallel`), label and annotation keys, and the service account name.
- `Pipeline.Warnings` lists deprecations (`PerAvailableWorker`); `pipeline.Main` prints them to stderr as `warning: ...` lines.
- `worker.Options.RegisterBackoff` sets the delays between registration retries (1s doubling to 10s by default).
- `cello.NoCredentials{}` sends no `Authorization` header whatever `CELLO_TOKEN_FILE` and `CELLO_TOKEN` say, for `worker.Options.Credentials` and `client.Options.Credentials`.
- `Worker.OnShutdown` registers cleanup hooks that run in order after the worker stopped, whether `Run` returns nil or an error.
- `worker.ErrTaskFailedFinal` and exit code 3 (`worker.ExitTaskFailedFinal`) for a single-task worker whose task failed with `NonRetryable`, so a Kubernetes Job can stop retrying it. The error still satisfies `ErrTaskFailed`.
- `cello.Error.RetryAfter` reads the `Retry-After` header; `cello.ErrRateLimited` classifies 429 answers, which are never retried.
- `workertest.Request.At` is the arrival time of a request.
- `workertest`: `FailNextRetryAfter`, `Task.Priority`, `Task.InputByReference`, `Registration.Scope`, `Result.RetryRequested` and `Result.RateLimited`. The fake validates and records the registration `scope` and advertises the `queue-scope` feature.
- `worker.Options.Scope` scopes a worker to one pipeline stage's queue in code; `CELLO_WORKER_NAMESPACE` and `CELLO_WORKER_PIPELINE` override it. The namespace and pipeline names are checked before registration.

### Changed

- `make conformance-negative` also runs a worker that sends malformed results (`CONFORMANCE_FAULT=bad-result`), which must fail the `result` scenario.
- `client.TriggerRun` rejects an idempotency key, concurrency key or trace header that cannot be sent as a header value before it sends anything, naming the header and not the value.
- Breaking: `pipeline.Worker.Replicas` is a `*pipeline.Replicas`, as a Job worker must not set it. Write `Replicas: &pipeline.Replicas{Min: 1, Max: 5}`.
- The default worker name is `HOSTNAME` (the pod name in Kubernetes) before `os.Hostname()`.
- `CELLO_WORKER_CAPACITY` and `CELLO_WORKER_DRAIN_TIMEOUT_SECONDS` ignore surrounding white space.
- Reported error messages are cut to 4096 bytes, the most the orchestrator keeps, without splitting a character.
- Error messages the worker reports no longer repeat task data: an input that does not decode as the typed handler's `In` reports the task, the type and the offset of the JSON error; a panic reports `panic: value of type T`; an output that does not encode reports its type. The worker's log carries the full text (`input does not decode`, `handler panicked` with the stack).
- The worker waits out the `Retry-After` of a 503 on registration, heartbeat, poll and result calls; a result or upload call that was told when to come back does not use up its retry attempts. `client.WaitRun` waits at least the `Retry-After` of an unavailable poll.
- `workertest` answers 401 with code `unauthenticated`, and 429 and 503 with the orchestrator's codes and `Retry-After` header (1 second, 5 for a 503 that is not a poll's).

## [0.4.0] - 2026-12-14

### Changed

- Module path `github.com/cellodotdev/cello-sdk-go` (and `/contrib/celloprom`, `/contrib/cellootel`); open source under the Apache License 2.0; no `GOPRIVATE` or git credentials needed.
- The OpenTelemetry tracer name of `contrib/cellootel` is `github.com/cellodotdev/cello-sdk-go/contrib/cellootel`.
- Tested against cello 0.3.0.

## [0.3.0] - 2026-12-09

### Added

- `pipeline.Worker.ImagePullSecrets` names the Secrets that pull a stage's image, written as `spec.stages[].worker.imagePullSecrets`.
- `pipeline.Worker.Env` and `pipeline.Worker.EnvFrom` set environment variables of a stage's worker container from literals, Secrets, ConfigMaps, pod fields and resource limits, written as `spec.stages[].worker.env` and `spec.stages[].worker.envFrom`.

## [0.2.0] - 2026-12-07

### Added

- Queue scope: `CELLO_WORKER_NAMESPACE` and `CELLO_WORKER_PIPELINE` scope the worker to one pipeline stage's queue, sent as the registration `scope`. Both or neither must be set.
- `CELLO_WORKER_DRAIN_TIMEOUT_SECONDS` (1 to 86400) overrides `Options.DrainTimeout`, so managed workers drain before their pod's grace period ends.

## [0.1.0] - 2026-12-06

First release.

### Added

- Worker runtime (`worker`): registration with protocol 1.0 and 1.1 negotiation, heartbeats with the stop list, long polling, results with retry, payloads by reference, session loss and re-registration.
- Typed handlers (`worker.Register`) next to raw handlers.
- Outcomes: `NonRetryable`, `Retry` and `RateLimited`, used only when the orchestrator advertises the matching feature.
- Task metadata, deadlines and cancellation: `Task` fields, `TaskFromContext`, and handler contexts that end with a cause (`ErrTaskStopped`, `ErrSessionLost`, `ErrShutdown`, `context.DeadlineExceeded`).
- Task pools: `Options.Capacity`, `CELLO_WORKER_CAPACITY` and per-task `Limit`.
- Graceful drain and shutdown with `SignalContext` and `Options.DrainTimeout`.
- Single-task lifecycle with `ExitCode` and `Main`.
- Pipelines (`pipeline`): struct types that mirror the Pipeline CRD, validation with manifest field paths, YAML manifest generation and a generator command helper; manifests are checked against the pinned CRD with envtest.
- Orchestrator client (`client`): trigger, get, wait for, cancel and list runs; list pipelines.
- Credentials: `cello.TokenFile`, `cello.StaticToken`, `CELLO_TOKEN_FILE` and `CELLO_TOKEN`; typed `ErrUnauthorized` and `ErrForbidden`.
- Observability: structured logs, `worker.Metrics`, interceptors and `OnFailure`; adapters `contrib/celloprom` (Prometheus) and `contrib/cellootel` (OpenTelemetry).
- Test kit (`worker/workertest`): in-memory orchestrator and `workertest.Run`.
- Conformance: a worker image that passes cello's protocol conformance suite, run in CI against the version in `cello.version`.

[Unreleased]: https://github.com/cellodotdev/cello-sdk-go/compare/v0.5.0...HEAD
[0.5.0]: https://github.com/cellodotdev/cello-sdk-go/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/cellodotdev/cello-sdk-go/releases/tag/v0.4.0

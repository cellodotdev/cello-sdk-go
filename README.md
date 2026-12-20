# cello-sdk-go

Go SDK for [Cello](https://github.com/cellodotdev/cello): write workers that handle pipeline tasks, declare pipelines in Go, and call the orchestrator API.

- Requires Go 1.27.
- The core module imports only the standard library.
- Worker protocol versions spoken: 1.0 and 1.1 ([`worker-v1.md`](https://github.com/cellodotdev/cello/blob/main/docs/protocol/worker-v1.md) is normative).

## Install

```sh
go get github.com/cellodotdev/cello-sdk-go
```

## Layout

| Path | Contents |
| --- | --- |
| `.` (package `cello`) | error type and credentials shared by all packages |
| `worker`, `worker/workertest` | worker runtime and its test kit |
| `pipeline` | pipeline types, validation and manifest generation |
| `client` | orchestrator API client |
| `examples` | `hello` and `single-task` workers, `pipelines` generator, `trigger` client |
| `conformance/worker` | worker image for cello's conformance runner |
| `contrib/celloprom`, `contrib/cellootel` | Prometheus and OpenTelemetry adapters (separate modules) |
| `test/crd` | envtest validation of generated manifests (separate module) |
| `test/contract` | the OpenAPI documents pinned from cello, which `client/contract_test.go` compares the client's operations with |

## Commands

| Command | Does |
| --- | --- |
| `make check` | lint, test with the race detector, build, dependency check |
| `make fmt` | format the Go code |
| `make test-crd` | validate generated manifests against the pinned Pipeline CRD with envtest (downloads the Kubernetes test binaries) |

Tools (Go 1.27.4, golangci-lint 2.15.0) come from [mise](https://mise.jdx.dev): run `mise install`.

## Workers

A worker is a process that registers with the orchestrator and handles the tasks of the task names it binds. `worker.Main` is the whole `main` function:

```go
func main() {
	os.Exit(worker.Main(worker.Options{}, func(w *worker.Worker) {
		worker.Register(w, "greet", func(_ context.Context, name string) (string, error) {
			return "hello " + name, nil
		})
	}))
}
```

The orchestrator URL comes from `CELLO_ORCHESTRATOR_URL`. A complete example is [`examples/hello`](examples/hello/main.go).

- **Typed and raw handlers.** `worker.Register` decodes the task input into the handler's parameter and encodes its result as the task output; input that does not decode fails the task without retry. `Worker.Handle` takes a raw `func(ctx, worker.Task) (any, error)` when the handler needs the input bytes.
- **Delivery is at-least-once.** A task can run again after a lost session, a timeout or a deregistration, so handlers must be idempotent.
- **Outcomes.** A returned error fails the task and the stage's retry policy decides what happens next. `worker.NonRetryable(err)` ends the task whatever the policy, `worker.Retry(after)` asks for another delivery without using up an attempt, and `worker.RateLimited(pause)` does the same and pauses the stage's queue when the stage declares `rateLimit.pause`. They work through `fmt.Errorf("...: %w", err)`. When the orchestrator does not advertise the matching protocol 1.1 feature, the outcome is reported as a plain failure and a warning is logged. Error messages are reported to the orchestrator and shown with the run, so never put task input or output in an error. The runtime follows the rule itself: an input that does not decode, a panic and an output that does not encode are reported by type and offset only, and the worker's log keeps the full text.
- **Context.** The handler context carries the task (`worker.TaskFromContext`) with its run, pipeline, stage and batch position, and ends with a cause (`context.Cause`): `context.DeadlineExceeded` at the task deadline, `worker.ErrTaskStopped` when the orchestrator stopped the task (run cancelled), `worker.ErrSessionLost`, or `worker.ErrShutdown`. A task past its deadline is never reported: the orchestrator times it out itself.
- **Shutdown.** On SIGTERM or SIGINT (`worker.SignalContext`) the worker stops polling, tells the orchestrator it is draining, lets running handlers finish for `Options.DrainTimeout` (20 s by default, below Kubernetes' 30 s), cancels the rest and deregisters. Unfinished tasks go back to the queue without using up an attempt. `Worker.OnShutdown(cleanup)` registers cleanup (closing pools, flushing metrics) that runs after all of that, in registration order, whether `Run` returns nil or an error; a hook that fails or panics is logged and the next one still runs. The environment variable `CELLO_WORKER_DRAIN_TIMEOUT_SECONDS` (1 to 86400) overrides `Options.DrainTimeout`, as orchestrator-managed Deployments set it to their pod's grace period less 10 seconds.
- **Backoff.** A registration that fails on the network or with a 5xx is retried with a delay that doubles from `Options.RegisterBackoff.Initial` (1 s) to `.Max` (10 s). The worker waits out the `Retry-After` of a 503 on registration, heartbeat, poll and result calls.

## Concurrency

The protocol gives each registration one capacity that all its task names share. `worker.Options.Capacity` sets it for the task names without a limit, and the environment variable `CELLO_WORKER_CAPACITY` (1 to 1024) overrides it, as orchestrator-managed Deployments set it. A task name registered with `worker.Limit(n)` gets a registration of its own with capacity `n`:

```go
w.Handle("score", score, worker.Limit(4)) // at most 4 score tasks at once
w.Handle("fetch", fetch)                  // shares Options.Capacity with the other unlimited tasks
```

A process runs at most `Capacity + sum of limits` tasks at once; across the cluster that is replicas times that, bounded per stage by `maxParallel`. A worker with limits appears as several workers in `GET /v1/workers`. See [ADR 0002](docs/adr/0002-task-pools.md).

A managed worker also serves one queue: `CELLO_WORKER_NAMESPACE` and `CELLO_WORKER_PIPELINE` name the pipeline stage whose tasks it takes, and the SDK sends them as the registration `scope`. Set both or neither; a worker with neither takes the tasks of its names in every pipeline. `worker.Options.Scope` sets the same scope in code; the variables win over it.

## Single-task workers and exit codes

`worker.Options{Lifecycle: worker.SingleTask}` registers a worker that handles one task and exits, for Kubernetes Jobs. It needs capacity 1 and takes no `Limit`. `Run` returns after the orchestrator accepted the first result and does not deregister: the orchestrator removes the worker itself. `worker.Main` turns the outcome into an exit status that a Job can read; `worker.ExitCode(err)` does the same for code that calls `Run` itself. A complete example is [`examples/single-task`](examples/single-task/main.go); the `shout` pipeline of [`examples/pipelines`](examples/pipelines/main.go) runs it with `Worker: &pipeline.Worker{Mode: pipeline.Job}`.

| Exit code | Constant | Meaning |
| --- | --- | --- |
| 0 | `worker.ExitOK` | the task succeeded, or a long-running worker shut down gracefully |
| 1 | `worker.ExitTaskFailed` | the task failed or asked for a retry (`errors.Is(err, worker.ErrTaskFailed)`) |
| 2 | `worker.ExitError` | anything else: invalid options or registration, rejected registration, lost session |
| 3 | `worker.ExitTaskFailedFinal` | the task failed without retry: `worker.NonRetryable`, reported as such (`errors.Is(err, worker.ErrTaskFailedFinal)`, which also satisfies `ErrTaskFailed`) |

## Orchestrator client

`client` calls every operation of the orchestrator API: it starts pipeline runs, waits for them,
cancels and retries them, reads their events and tasks, and reads pipelines, queues, audit records,
workers and (development only) bare tasks. It
reads `CELLO_ORCHESTRATOR_URL` when `Options.BaseURL` is empty.

Trigger a run and wait for its result (a command-line version is [`examples/trigger`](examples/trigger/main.go)):

```go
c, err := client.New(client.Options{})
if err != nil {
	return err
}
run, _, err := c.TriggerRun(ctx, "cello-dev", "customer-email", client.TriggerOptions{
	Input:          map[string]string{"email": "ada@example.com"},
	IdempotencyKey: "welcome-ada-1",
})
if err != nil {
	return err
}
done, err := c.WaitRun(ctx, run.ID, client.WaitOptions{Interval: 2 * time.Second})
if err != nil {
	return err
}
if done.State != client.RunSucceeded {
	return fmt.Errorf("run %s ended %s: %s", done.ID, done.State, done.Error)
}
```

`TriggerRun` returns `created` false when `IdempotencyKey` or `ConcurrencyKey` matched a run
that already exists, so a retried trigger does not start a second run. Errors satisfy
`cello.ErrNotFound`, `cello.ErrConflict`, `cello.ErrRateLimited` (429) or `cello.ErrUnavailable`;
`cello.Error.RetryAfter` carries the response's `Retry-After`. `WaitRun` retries
`ErrUnavailable` on its next poll, after the `Retry-After` when there is one. A 429 is never retried
for you.

## Authentication

Workers and the client send `Authorization: Bearer <token>` with every request when a credential source is configured. `worker.Options.Credentials` and `client.Options.Credentials` take a `cello.CredentialSource`; when nil they use `cello.CredentialsFromEnv()`:

| Source | Configured by |
| --- | --- |
| `cello.TokenFile(path)` | `CELLO_TOKEN_FILE`; read on every request, so a rotated projected ServiceAccount token is picked up |
| `cello.StaticToken(token)` | `CELLO_TOKEN` (the file wins when both are set) |

With neither variable set no `Authorization` header is sent; `cello.NoCredentials{}` sends none even when they are set. A token is never logged or put in an error message; `StaticToken` prints as `REDACTED`. A 401 or 403 satisfies `errors.Is(err, cello.ErrUnauthorized)` or `cello.ErrForbidden` and is never retried: a worker whose registration is refused returns the error from `Run`, and one whose heartbeat or poll is refused ends its session with it.

Cello's authentication model is described in its [ADR-0014](https://github.com/cellodotdev/cello/blob/main/docs/adr/0014-authentication-and-authorization.md). The header and the two environment variables live in one place (`internal/httpapi` and `cello.CredentialsFromEnv`), so they can change with a new SDK version.

## Observability

- **Logs.** `Options.Logger` (default `slog.Default()`) receives `registered`, `task claimed`, `task reported` (with `status`), `task released` (with `reason`: `stopped`, `session_lost`, `shutdown`, `deadline`, `input_gone`, `result_conflict`, `result_dropped`) and `deregistered` at info, and the problems at warn. Keys are snake_case: `worker_id` on every line of a registered session, `task_id`, `task_name`, `attempt` on task lines and, for tasks of a run, `run_id`, `namespace`, `pipeline` and `stage`.
- **Metrics.** `Options.Metrics` takes a `worker.Metrics` (`TaskStarted`, `TaskFinished` with the reported status or `dropped`). The module [`contrib/celloprom`](contrib/celloprom) registers `cello_worker_task_results_total`, `cello_worker_task_duration_seconds` and `cello_worker_tasks_in_flight` with a Prometheus registerer ([ADR 0003](docs/adr/0003-prometheus-adapter.md)).
- **Traces.** `Options.Interceptors` wrap every handler. [`contrib/cellootel`](contrib/cellootel) starts a span per task as a child of the delivery's `traceparent` ([ADR 0004](docs/adr/0004-opentelemetry-adapter.md)).
- **Error reporting.** `Options.OnFailure(ctx, task, err)` is called once for every result sent as failed, before it is sent, for reporters such as Sentry.

```go
m, err := celloprom.New(prometheus.DefaultRegisterer)
if err != nil {
	return err
}
w, err := worker.New(worker.Options{
	Metrics:      m,
	Interceptors: []worker.Interceptor{cellootel.Interceptor(otel.GetTracerProvider())},
	OnFailure:    func(ctx context.Context, t worker.Task, err error) { sentry.CaptureException(err) },
})
```

The adapters are separate Go modules so that the core module keeps no dependency: `go get github.com/cellodotdev/cello-sdk-go/contrib/celloprom` (or `cellootel`).

## Testing handlers

`worker/workertest` is an in-memory orchestrator that implements the worker routes of the protocol. `workertest.Run` pushes one task through a real worker (registration, polling, the result body) and returns what the orchestrator recorded:

```go
res, err := workertest.Run(ctx, func(w *worker.Worker) {
	worker.Register(w, "greet", greet)
}, workertest.Task{Name: "greet", Input: "ada", Attempt: 2, Deadline: time.Now().Add(time.Minute)})
if err != nil {
	t.Fatal(err)
}
var out string
if err := res.DecodeOutput(&out); err != nil { ... } // res.Status, res.NonRetryable(), res.Error
```

The `Attempt` and `Deadline` of the task are what the handler sees through `worker.TaskFromContext` and its context. A failing handler yields a `Result`, not an error from `Run`.

For several tasks, injected failures (`FailNext`), a stopped task (`Stop`), a lost session (`ForgetWorkers`) or the exact requests a worker made (`Requests`), use `workertest.NewOrchestrator()` directly: it is an `http.Handler` and an `http.RoundTripper`, so `worker.Options{BaseURL: o.URL(), HTTPClient: o.Client()}` talks to it without a socket. Inside `testing/synctest` the protocol's whole-second timings run in virtual time, which is how this repository tests the runtime. See the package documentation for what the fake does and does not implement.

## Pipelines

Declare pipelines in Go and generate the `Pipeline` manifests cello applies (`cello.dev/v1alpha1`). The types are plain structs that mirror the CRD; `Validate` checks the same rules the CRD applies, and the manifests are checked against the pinned CRD in `make test-crd` (see `docs/adr/0005-pipeline-manifests.md`).

```go
import "github.com/cellodotdev/cello-sdk-go/pipeline"

func pipelines() []pipeline.Pipeline {
	return []pipeline.Pipeline{{
		Name:      "product-discovery",
		Namespace: "default",
		Schedule:  "*/15 * * * *",
		Stages: []pipeline.Stage{{
			Name:  "discover",
			Image: "ghcr.io/example/product-discovery:0.1.0",
		}},
	}}
}
```

Generate manifests with a command that calls `pipeline.Main`:

```sh
go run ./examples/pipelines                    # print all documents to stdout
go run ./examples/pipelines -o deploy/pipelines # write one <namespace>.<name>.yaml per pipeline
```

`-o` writes one file per pipeline, named `<namespace>.<name>.yaml` (or `<name>.yaml` without a namespace). Validation or write errors exit 1, bad flags exit 2. Generated files start with `# Generated by cello-sdk-go. DO NOT EDIT.`; change the Go declaration and regenerate.

### Builder-to-manifest mapping

Each row is one Go field. Paths are manifest paths; `[]` marks a list item. Optional fields are omitted from the manifest when they hold their zero value (`nil` or `0`).

| Go type | Go field | Manifest path | Omitted when |
| --- | --- | --- | --- |
| `Pipeline` | `Name` | `metadata.name` | never (required) |
| `Pipeline` | `Namespace` | `metadata.namespace` | empty |
| `Pipeline` | `Labels` | `metadata.labels` | no entries |
| `Pipeline` | `Annotations` | `metadata.annotations` | no entries |
| `Pipeline` | `Schedule` | `spec.schedule` | empty |
| `Pipeline` | `Suspend` | `spec.suspend` | false |
| `Pipeline` | `HistoryLimit` | `spec.historyLimit` | nil |
| `HistoryLimit` | `Succeeded` | `spec.historyLimit.succeeded` | nil |
| `HistoryLimit` | `Failed` | `spec.historyLimit.failed` | nil |
| `Pipeline` | `ConcurrencyPolicy` | `spec.concurrencyPolicy` | empty |
| `Pipeline` | `RunTimeout` | `spec.runTimeout` | zero |
| `Pipeline` | `Stages` | `spec.stages[]` | never (1 to 64 stages) |
| `Stage` | `Name` | `spec.stages[].name` | never (required) |
| `Stage` | `Image` | `spec.stages[].image` | never (required) |
| `Stage` | `Command` | `spec.stages[].command` | no entries |
| `Stage` | `FanOut` | `spec.stages[].fanOut` | empty |
| `Stage` | `BatchSize` | `spec.stages[].batchSize` | zero |
| `Stage` | `MaxParallel` | `spec.stages[].maxParallel` | zero |
| `Stage` | `Retry` | `spec.stages[].retry` | nil |
| `Retry` | `MaxAttempts` | `spec.stages[].retry.maxAttempts` | never when `Retry` is set |
| `Retry` | `Backoff` | `spec.stages[].retry.backoff` | nil |
| `Backoff` | `Type` | `spec.stages[].retry.backoff.type` | never when `Backoff` is set |
| `Backoff` | `Initial` | `spec.stages[].retry.backoff.initial` | never when `Backoff` is set |
| `Backoff` | `Max` | `spec.stages[].retry.backoff.max` | zero |
| `Stage` | `FailurePolicy` | `spec.stages[].failurePolicy` | empty |
| `Stage` | `MaxFailedPercent` | `spec.stages[].maxFailedPercent` | nil |
| `Stage` | `RateLimit` | `spec.stages[].rateLimit` | nil |
| `RateLimit` | `Max` | `spec.stages[].rateLimit.max` | zero |
| `RateLimit` | `Period` | `spec.stages[].rateLimit.period` | zero |
| `RateLimit` | `Pause` | `spec.stages[].rateLimit.pause` | nil |
| `RateLimitPause` | `Initial` | `spec.stages[].rateLimit.pause.initial` | never when `Pause` is set |
| `RateLimitPause` | `Max` | `spec.stages[].rateLimit.pause.max` | never when `Pause` is set |
| `Stage` | `Timeout` | `spec.stages[].timeout` | zero |
| `Stage` | `Worker` | `spec.stages[].worker` | nil |
| `Worker` | `Mode` | `spec.stages[].worker.mode` (`Deployment` or `Job`) | empty (the CRD default, Deployment) |
| `Worker` | `Replicas` | `spec.stages[].worker.replicas` | nil; required for Deployment, not allowed for Job |
| `Replicas` | `Min` | `spec.stages[].worker.replicas.min` | never (always written) |
| `Replicas` | `Max` | `spec.stages[].worker.replicas.max` | never (always written) |
| `Worker` | `Capacity` | `spec.stages[].worker.capacity` | zero |
| `Worker` | `Env` | `spec.stages[].worker.env[]` | no entries |
| `Worker` | `EnvFrom` | `spec.stages[].worker.envFrom[]` | no entries |
| `Worker` | `Resources` | `spec.stages[].worker.resources` (`claims`, `limits`, `requests`; quantities are strings) | nil |
| `Worker` | `ServiceAccountName` | `spec.stages[].worker.serviceAccountName` | empty |
| `Worker` | `ImagePullSecrets` | `spec.stages[].worker.imagePullSecrets[].name` | no entries |
| `Worker` | `NodeSelector` | `spec.stages[].worker.nodeSelector` | no entries |
| `Worker` | `Tolerations` | `spec.stages[].worker.tolerations[]` (`Toleration`: `effect`, `key`, `operator`, `tolerationSeconds`, `value`) | no entries |
| `Worker` | `TerminationGracePeriodSeconds` | `spec.stages[].worker.terminationGracePeriodSeconds` | nil (0 is written) |
| `Worker` | `PodLabels` | `spec.stages[].worker.podLabels` | no entries |
| `Worker` | `PodAnnotations` | `spec.stages[].worker.podAnnotations` | no entries |
| `Worker` | `PodSecurityContext` | `spec.stages[].worker.podSecurityContext` (`PodSecurityContext`, every field of the core/v1 type) | nil |
| `Worker` | `SecurityContext` | `spec.stages[].worker.securityContext` (`SecurityContext`, every field of the core/v1 type) | nil |
| `EnvVar` | `Name` | `spec.stages[].worker.env[].name` | never (required) |
| `EnvVar` | `Value` | `spec.stages[].worker.env[].value` | empty |
| `EnvVar` | `ValueFrom` | `spec.stages[].worker.env[].valueFrom` | nil |
| `EnvVarSource` | `SecretKeyRef` | `spec.stages[].worker.env[].valueFrom.secretKeyRef` | nil |
| `EnvVarSource` | `ConfigMapKeyRef` | `spec.stages[].worker.env[].valueFrom.configMapKeyRef` | nil |
| `EnvVarSource` | `FieldRef` | `spec.stages[].worker.env[].valueFrom.fieldRef` | nil |
| `EnvVarSource` | `ResourceFieldRef` | `spec.stages[].worker.env[].valueFrom.resourceFieldRef` | nil |
| `EnvVarSource` | `FileKeyRef` | `spec.stages[].worker.env[].valueFrom.fileKeyRef` (`key`, `optional`, `path`, `volumeName`) | nil |
| `KeyRef` | `Name` | `spec.stages[].worker.env[].valueFrom.{secretKeyRef,configMapKeyRef}.name` | never (required) |
| `KeyRef` | `Key` | `spec.stages[].worker.env[].valueFrom.{secretKeyRef,configMapKeyRef}.key` | never (required) |
| `KeyRef` | `Optional` | `spec.stages[].worker.env[].valueFrom.{secretKeyRef,configMapKeyRef}.optional` | `false` |
| `FieldRef` | `APIVersion` | `spec.stages[].worker.env[].valueFrom.fieldRef.apiVersion` | empty |
| `FieldRef` | `FieldPath` | `spec.stages[].worker.env[].valueFrom.fieldRef.fieldPath` | never (required) |
| `ResourceFieldRef` | `ContainerName` | `spec.stages[].worker.env[].valueFrom.resourceFieldRef.containerName` | empty |
| `ResourceFieldRef` | `Resource` | `spec.stages[].worker.env[].valueFrom.resourceFieldRef.resource` | never (required) |
| `ResourceFieldRef` | `Divisor` | `spec.stages[].worker.env[].valueFrom.resourceFieldRef.divisor` | empty |
| `EnvFromSource` | `Prefix` | `spec.stages[].worker.envFrom[].prefix` | empty |
| `EnvFromSource` | `SecretRef` | `spec.stages[].worker.envFrom[].secretRef` | nil |
| `EnvFromSource` | `ConfigMapRef` | `spec.stages[].worker.envFrom[].configMapRef` | nil |
| `SourceRef` | `Name` | `spec.stages[].worker.envFrom[].{secretRef,configMapRef}.name` | never (required) |
| `SourceRef` | `Optional` | `spec.stages[].worker.envFrom[].{secretRef,configMapRef}.optional` | `false` |

Durations render with `time.Duration.String()`, for example `"30m0s"` or `"10s"`.

## Conformance

Cello ships a black-box conformance runner for the worker protocol ([`worker-v1.md`](https://github.com/cellodotdev/cello/blob/main/docs/protocol/worker-v1.md), "Conformance suite"). The `conformance` CI job runs it against [`conformance/worker`](conformance/worker), a worker built from this module, and fails when any of the eleven scenarios fails. The scenario report is uploaded as the workflow artifact `conformance-report`, and the job is a required check on pull requests.

- **The pin.** `cello.version` holds the cello image tag (today `0.3.0`, a cello release). The job pulls `ghcr.io/cellodotdev/cello-orchestrator:<tag>` and `ghcr.io/cellodotdev/cello-conformance:<tag>`. The Pipeline CRD in `test/crd/testdata` and the OpenAPI documents in `test/contract/testdata` are pinned to the same version.
- **Run it locally** (Docker running): `make conformance`. To build cello from a checkout at the pinned version: `CELLO_SRC=../cello make conformance`. `make conformance-negative` runs a worker that never heartbeats and one that sends malformed results, and passes only when the runner reports `FAIL heartbeat:` and `FAIL result:` for them. Reports land in `.build/conformance/`.
- **Bump the pin.** Check out cello at the new version and run `make pin-cello version=<tag> src=<checkout>`. It checks that the checkout is at the tag, writes `cello.version` and copies the CRD and the two OpenAPI documents. Review the diff of `test/crd/testdata` and `test/contract/testdata`, then run `make check test-crd conformance`.

## Compatibility

| SDK version | Worker protocol | Tested against cello | Pipeline CRD |
| --- | --- | --- | --- |
| `v0.5.0` | 1.0, 1.1 | `0.3.0` | `cello.dev/v1alpha1` |
| `v0.4.0` | 1.0, 1.1 | `0.3.0` | `cello.dev/v1alpha1` |

The worker runtime offers both protocol versions at registration and uses what the orchestrator selects; features that need 1.1 are used only when the register response advertises them. The "tested against" column is `cello.version`, the build the conformance job and the CRD copy in `test/crd` are pinned to. Cello's [version compatibility policy](https://github.com/cellodotdev/cello/blob/main/docs/compatibility.md) governs what a cello release may change.

## Releasing

Versions follow [Semantic Versioning](https://semver.org/); before `v1.0.0` a minor version may change the API. Move the `[Unreleased]` entries of `CHANGELOG.md` under a heading for the new version (`## [X.Y.Z] - <date>`), then:

1. Tag the commit on `main`: `git tag vX.Y.Z && git push origin vX.Y.Z`. The `Release` workflow runs lint and the tests, checks that `CHANGELOG.md` has a heading for the version (a pre-release tag such as `v0.1.0-rc.1` needs the heading of `0.1.0`) and creates a GitHub Release with generated notes, marked as a pre-release when the tag has a suffix.
2. Tag the same commit for each nested module: `contrib/celloprom/vX.Y.Z` and `contrib/cellootel/vX.Y.Z`. Their `go.mod` files must already require the root module at `vX.Y.Z` (the `replace` directive points the repository's own build at `../..` and is ignored by consumers).

`go get github.com/cellodotdev/cello-sdk-go@vX.Y.Z` resolves the root module in a clean module.

## License

Licensed under the [Apache License 2.0](LICENSE). Copyright 2026 The Cello Authors.

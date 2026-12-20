// Package worker is the runtime for processes that handle Cello tasks. It speaks
// worker protocol 1.0 and 1.1 (docs/protocol/worker-v1.md in the cello repository).
//
// A Worker registers with the orchestrator, keeps the registration alive with
// heartbeats, long-polls for tasks and runs the handler bound to each task name:
//
//	w, err := worker.New(worker.Options{})
//	if err != nil { ... }
//	w.Handle("greet", func(ctx context.Context, t worker.Task) (any, error) { ... })
//	err = w.Run(ctx)
//
// # Delivery
//
// Delivery is at-least-once. A task can run again after a lost session, a
// timeout or a deregistration, so handlers must be idempotent.
//
// # Concurrency
//
// The protocol gives a registration one capacity, shared by all its task names, and the
// orchestrator never assigns more tasks than that. Options.Capacity (overridden by the
// environment variable CELLO_WORKER_CAPACITY, which managed Deployments inject) sets it for
// the task names registered without a limit. A task name registered with Limit(n) gets a
// registration of its own with capacity n, so at most n of its tasks run at once.
//
// One process therefore runs at most Capacity plus the sum of its limits tasks at once, and a
// stage's tasks across the cluster are bounded by replicas times that, and by the stage's
// maxParallel. The runtime reports each registration under the worker name; a worker with
// limits shows up as several workers in GET /v1/workers.
//
// # Managed workers
//
// Workers that the orchestrator manages set CELLO_WORKER_NAMESPACE and CELLO_WORKER_PIPELINE,
// which scope the worker to one pipeline stage's queue and are sent at registration (set both or
// neither; Options.Scope sets the same in code and the variables win), and CELLO_WORKER_DRAIN_TIMEOUT_SECONDS (1 to 86400), which overrides
// Options.DrainTimeout so that the drain ends before the pod's grace period does.
//
// # Run
//
// Run serves tasks until its context ends, then shuts down gracefully and returns
// nil. It returns an error when a handler registration is invalid, when the
// orchestrator rejects the registration, or when the session is lost in the
// single-task lifecycle. A long-running worker registers again after losing its session.
// A single-task worker's Run returns after its one task: nil when it succeeded, an error
// that satisfies errors.Is(err, ErrTaskFailed) when it failed, and ErrTaskFailedFinal as well when
// it failed without retry. ExitCode maps these to a
// process status and Main does the whole job.
package worker

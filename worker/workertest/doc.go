// Package workertest tests Cello workers without a real orchestrator.
//
// Run is the shortest path: it runs one task through a real worker against a fresh in-memory
// orchestrator and returns the recorded Result, so a handler test covers registration, polling
// and the result body, not just the handler function:
//
//	res, err := workertest.Run(ctx, func(w *worker.Worker) {
//		worker.Register(w, "greet", greet)
//	}, workertest.Task{Name: "greet", Input: "ada", Attempt: 2})
//
// Orchestrator is the fake underneath, for tests that need more: several tasks, failures
// injected with FailNext, a stopped task, a forgotten session, the requests a worker made.
// It is an http.Handler and an http.RoundTripper, so a worker can talk to it in memory:
//
//	o := workertest.NewOrchestrator()
//	w, err := worker.New(worker.Options{BaseURL: o.URL(), HTTPClient: o.Client()})
//
// # Fidelity
//
// The fake implements the worker routes of docs/protocol/worker-v1.md (cello repository):
// registration with version negotiation and the field rules, the heartbeat with the stop list,
// long-polling assignment, oldest first and up to the worker's capacity, results with the retry,
// non-retryable and stage-pause outcomes, task deadlines (a task past its
// deadline fails with message timeout and is listed in the next stop list), drain, input and output payloads by reference, and deregistration. The register
// response lists the eight protocol 1.1 features unless WithFeatures or WithProtocolVersion say
// otherwise.
//
// It is a protocol double, not a second orchestrator. It does not run pipelines or apply stage
// policies (retry backoff, rate limits and pauses, maxParallel), does not remove silent workers,
// and does not implement GET /v1/workers. Request bodies are capped at maxInlineBytes and the
// output upload answers 413 without payload storage, as the orchestrator does. A task queued with
// a Deadline keeps it for its first delivery; a redelivery gets the same timeout again. Time comes from
// the time package, so tests run inside testing/synctest finish in virtual time.
//
// Inside a synctest bubble, create the Orchestrator inside the bubble: its poll hold uses
// timers and channels.
package workertest

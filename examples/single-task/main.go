// Command single-task is a worker for a Kubernetes Job: it handles one task and exits.
// Run it as the worker of a stage with `Worker: &pipeline.Worker{Mode: pipeline.Job}`
// (see examples/pipelines).
//
// The exit status tells the Job what happened:
//
//	0  the task succeeded
//	1  the task failed or asked for a retry; the orchestrator may deliver it again
//	2  anything else: invalid options, a rejected registration, a lost session, a shutdown
//	   before the task was reported
//	3  the task failed without retry (worker.NonRetryable)
package main

import (
	"context"
	"os"
	"strings"

	"github.com/cellodotdev/cello-sdk-go/worker"
)

func main() {
	os.Exit(worker.Main(worker.Options{Lifecycle: worker.SingleTask}, func(w *worker.Worker) {
		worker.Register(w, "shout", func(_ context.Context, text string) (string, error) {
			return strings.ToUpper(text), nil
		})
	}))
}

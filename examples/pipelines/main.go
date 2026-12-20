// Command pipelines prints or writes the Pipeline manifests this service deploys.
//
//	go run ./examples/pipelines                 # print to stdout
//	go run ./examples/pipelines -o deploy/pipelines
package main

import (
	"os"
	"time"

	"github.com/cellodotdev/cello-sdk-go/pipeline"
)

func pipelines() []pipeline.Pipeline {
	return []pipeline.Pipeline{
		{
			Name:              "product-discovery",
			Namespace:         "default",
			Schedule:          "*/15 * * * *",
			ConcurrencyPolicy: pipeline.Forbid,
			RunTimeout:        30 * time.Minute,
			Stages: []pipeline.Stage{
				{
					Name:    "discover",
					Image:   "ghcr.io/cellodotdev/product-discovery:0.1.0",
					Command: []string{"/app/discover"},
					Timeout: 5 * time.Minute,
				},
				{
					Name:      "enrich",
					Image:     "ghcr.io/cellodotdev/product-discovery:0.1.0",
					Command:   []string{"/app/enrich"},
					FanOut:    pipeline.PerItem,
					BatchSize: 50,
					Retry: &pipeline.Retry{
						MaxAttempts: 3,
						Backoff: &pipeline.Backoff{
							Type:    pipeline.Exponential,
							Initial: 10 * time.Second,
							Max:     2 * time.Minute,
						},
					},
					Timeout: 10 * time.Minute,
					Worker: &pipeline.Worker{
						Replicas: &pipeline.Replicas{Min: 1, Max: 5},
						Capacity: 4,
					},
				},
			},
		},
		{
			Name:       "shout",
			Namespace:  "default",
			RunTimeout: 5 * time.Minute,
			Stages: []pipeline.Stage{
				{
					Name:        "shout",
					Image:       "ghcr.io/cellodotdev/shout:0.1.0",
					Command:     []string{"/app/shout"},
					MaxParallel: 2,
					Timeout:     time.Minute,
					// One pod per task, running the single-task worker of examples/single-task.
					Worker: &pipeline.Worker{Mode: pipeline.Job, Capacity: 1},
				},
			},
		},
	}
}

func main() {
	os.Exit(pipeline.Main(os.Args[1:], os.Stdout, os.Stderr, pipelines()...))
}

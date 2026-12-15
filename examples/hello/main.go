// Command hello is a complete cello worker with one typed handler.
package main

import (
	"context"
	"os"

	"github.com/cellodotdev/cello-sdk-go/worker"
)

func main() {
	os.Exit(worker.Main(worker.Options{}, func(w *worker.Worker) {
		worker.Register(w, "greet", func(_ context.Context, name string) (string, error) {
			return "hello " + name, nil
		})
	}))
}

package worker_test

import (
	"context"
	"fmt"

	"github.com/cellodotdev/cello-sdk-go/worker"
	"github.com/cellodotdev/cello-sdk-go/worker/workertest"
)

// Register binds a typed handler: the task input is decoded into the parameter and the result is
// encoded as the task output. workertest.Run pushes one task through it.
func ExampleRegister() {
	greet := func(_ context.Context, name string) (string, error) {
		return "hello " + name, nil
	}

	res, err := workertest.Run(context.Background(), func(w *worker.Worker) {
		worker.Register(w, "greet", greet)
	}, workertest.Task{Name: "greet", Input: "ada"})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	fmt.Println(res.Status, string(res.Output))
	// Output: succeeded "hello ada"
}

// NonRetryable marks a failure as final, whatever the stage's retry policy says.
func ExampleNonRetryable() {
	res, err := workertest.Run(context.Background(), func(w *worker.Worker) {
		worker.Register(w, "parse", func(context.Context, string) (int, error) {
			return 0, worker.NonRetryable(fmt.Errorf("%q is not a number", "x"))
		})
	}, workertest.Task{Name: "parse", Input: "x", MaxAttempts: 3})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	fmt.Println(res.Status, res.NonRetryable(), res.Error)
	// Output: failed true "x" is not a number
}

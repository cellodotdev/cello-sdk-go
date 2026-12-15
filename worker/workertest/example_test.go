package workertest_test

import (
	"context"
	"errors"
	"fmt"

	"github.com/cellodotdev/cello-sdk-go/worker"
	"github.com/cellodotdev/cello-sdk-go/worker/workertest"
)

// A typed handler runs through a real worker against the in-memory orchestrator, with the input
// and the attempt the test chooses.
func Example() {
	greet := func(ctx context.Context, name string) (string, error) {
		task, _ := worker.TaskFromContext(ctx)
		return fmt.Sprintf("hello %s (attempt %d)", name, task.Attempt), nil
	}

	res, err := workertest.Run(context.Background(), func(w *worker.Worker) {
		worker.Register(w, "greet", greet)
	}, workertest.Task{Name: "greet", Input: "ada", Attempt: 2})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	var out string
	if err := res.DecodeOutput(&out); err != nil {
		fmt.Println("error:", err)
		return
	}
	fmt.Println(res.Status, out)
	// Output: succeeded hello ada (attempt 2)
}

// A handler failure is a Result, so a test can check whether the failure is final.
func ExampleRun_nonRetryable() {
	res, err := workertest.Run(context.Background(), func(w *worker.Worker) {
		worker.Register(w, "parse", func(context.Context, string) (string, error) {
			return "", worker.NonRetryable(errors.New("not a number"))
		})
	}, workertest.Task{Name: "parse", Input: "x"})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	fmt.Println(res.Status, res.NonRetryable(), res.Error)
	// Output: failed true not a number
}

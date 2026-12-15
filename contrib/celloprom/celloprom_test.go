package celloprom_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/cellodotdev/cello-sdk-go/contrib/celloprom"
	"github.com/cellodotdev/cello-sdk-go/worker"
)

func TestMetricsCountResultsByTaskAndStatus(t *testing.T) {
	reg := prometheus.NewRegistry()
	m, err := celloprom.New(reg)
	if err != nil {
		t.Fatal(err)
	}
	var _ worker.Metrics = m

	m.TaskStarted("echo")
	m.TaskStarted("echo")
	m.TaskStarted("other")
	const inFlight = `
# HELP cello_worker_tasks_in_flight Tasks the worker received and has not finished.
# TYPE cello_worker_tasks_in_flight gauge
cello_worker_tasks_in_flight{task_name="echo"} 2
cello_worker_tasks_in_flight{task_name="other"} 1
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(inFlight), "cello_worker_tasks_in_flight"); err != nil {
		t.Fatal(err)
	}

	m.TaskFinished("echo", worker.StatusSucceeded, 250*time.Millisecond)
	m.TaskFinished("echo", worker.StatusFailed, time.Second)
	m.TaskFinished("other", worker.StatusDropped, time.Second)
	const results = `
# HELP cello_worker_task_results_total Tasks the worker finished, by task name and status.
# TYPE cello_worker_task_results_total counter
cello_worker_task_results_total{status="dropped",task_name="other"} 1
cello_worker_task_results_total{status="failed",task_name="echo"} 1
cello_worker_task_results_total{status="succeeded",task_name="echo"} 1
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(results), "cello_worker_task_results_total"); err != nil {
		t.Fatal(err)
	}
	const drained = `
# HELP cello_worker_tasks_in_flight Tasks the worker received and has not finished.
# TYPE cello_worker_tasks_in_flight gauge
cello_worker_tasks_in_flight{task_name="echo"} 0
cello_worker_tasks_in_flight{task_name="other"} 0
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(drained), "cello_worker_tasks_in_flight"); err != nil {
		t.Fatal(err)
	}
	if n, err := testutil.GatherAndCount(reg, "cello_worker_task_duration_seconds"); err != nil || n != 3 {
		t.Fatalf("duration series = %d, %v, want 3 (one per task name and status)", n, err)
	}
}

func TestNewReportsDuplicateRegistration(t *testing.T) {
	reg := prometheus.NewRegistry()
	if _, err := celloprom.New(reg); err != nil {
		t.Fatal(err)
	}
	_, err := celloprom.New(reg)
	var already prometheus.AlreadyRegisteredError
	if !errors.As(err, &already) {
		t.Fatalf("second New error = %v, want AlreadyRegisteredError", err)
	}
}

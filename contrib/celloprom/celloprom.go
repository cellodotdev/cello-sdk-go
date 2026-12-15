// Package celloprom exports the metrics of a cello worker to Prometheus. It is a separate module
// so that the SDK's core keeps no third-party dependency (docs/adr/0003-prometheus-adapter.md).
//
//	m, err := celloprom.New(prometheus.DefaultRegisterer)
//	if err != nil { ... }
//	w, err := worker.New(worker.Options{Metrics: m})
package celloprom

import (
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/cellodotdev/cello-sdk-go/worker"
)

// Metrics implements worker.Metrics with three collectors:
//
//   - cello_worker_task_results_total{task_name,status}: tasks ended, by reported status
//     (succeeded, failed, retry) or dropped
//   - cello_worker_task_duration_seconds{task_name,status}: time from receipt to the end
//   - cello_worker_tasks_in_flight{task_name}: tasks received and not yet ended
type Metrics struct {
	results  *prometheus.CounterVec
	duration *prometheus.HistogramVec
	inFlight *prometheus.GaugeVec
}

var _ worker.Metrics = (*Metrics)(nil)

// New creates the collectors and registers them with reg. A nil reg leaves them unregistered.
func New(reg prometheus.Registerer) (*Metrics, error) {
	m := &Metrics{
		results: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cello_worker_task_results_total",
			Help: "Tasks the worker finished, by task name and status.",
		}, []string{"task_name", "status"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "cello_worker_task_duration_seconds",
			Help:    "Seconds from receiving a task to its end, by task name and status.",
			Buckets: prometheus.DefBuckets,
		}, []string{"task_name", "status"}),
		inFlight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "cello_worker_tasks_in_flight",
			Help: "Tasks the worker received and has not finished.",
		}, []string{"task_name"}),
	}
	if reg == nil {
		return m, nil
	}
	for _, c := range []prometheus.Collector{m.results, m.duration, m.inFlight} {
		if err := reg.Register(c); err != nil {
			return nil, fmt.Errorf("celloprom: register: %w", err)
		}
	}
	return m, nil
}

// TaskStarted implements worker.Metrics.
func (m *Metrics) TaskStarted(taskName string) {
	m.inFlight.WithLabelValues(taskName).Inc()
}

// TaskFinished implements worker.Metrics.
func (m *Metrics) TaskFinished(taskName, status string, duration time.Duration) {
	m.inFlight.WithLabelValues(taskName).Dec()
	m.results.WithLabelValues(taskName, status).Inc()
	m.duration.WithLabelValues(taskName, status).Observe(duration.Seconds())
}

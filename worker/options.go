package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"time"

	cello "github.com/cellodotdev/cello-sdk-go"
)

// Lifecycle says how long a worker process lives.
type Lifecycle string

// Worker lifecycles of the protocol.
const (
	// LongRunning workers serve tasks until shut down and register again after losing their session.
	LongRunning Lifecycle = "long-running"
	// SingleTask workers handle one task and exit; the orchestrator requires capacity 1 for them.
	SingleTask Lifecycle = "single-task"
)

// Defaults of Options; the zero value of each field selects them.
const (
	defaultRequestTimeout    = 10 * time.Second
	defaultPollTimeoutMargin = 10 * time.Second
	defaultResultAttempts    = 5
	defaultResultDelay       = time.Second
	defaultDrainTimeout      = 20 * time.Second
)

// RetryPolicy bounds how often a call that failed on the network or with a 5xx is repeated.
type RetryPolicy struct {
	MaxAttempts  int           // tries in total; zero: 5
	InitialDelay time.Duration // zero: 1s; doubles after every try
}

// Options configures a Worker. The zero value is usable when CELLO_ORCHESTRATOR_URL is set.
type Options struct {
	BaseURL           string        // empty: CELLO_ORCHESTRATOR_URL
	Name              string        // empty: os.Hostname(), "worker" if that fails
	Lifecycle         Lifecycle     // zero: LongRunning
	Capacity          int           // concurrent tasks of the shared pool; CELLO_WORKER_CAPACITY overrides; zero: 1
	HTTPClient        *http.Client  // nil: &http.Client{}
	RequestTimeout    time.Duration // zero: 10s; every call except the long poll
	PollTimeoutMargin time.Duration // zero: 10s; added to the orchestrator's pollTimeoutSeconds
	ResultRetry       RetryPolicy   // result, output upload and input fetch
	Logger            *slog.Logger  // nil: slog.Default()
	// Credentials supplies the bearer token sent with every request. Nil: cello.CredentialsFromEnv,
	// which reads CELLO_TOKEN_FILE or CELLO_TOKEN and sends nothing when neither is set.
	Credentials cello.CredentialSource
	// Metrics receives task starts and ends. Nil: no metrics.
	Metrics Metrics
	// OnFailure is called once for every result the worker is about to send as failed (handler
	// errors, panics, a missing handler, an output that does not encode, an upload the
	// orchestrator refused) with the task and the error, for error reporters such as Sentry. Its
	// context carries the task (TaskFromContext) and is not cancelled with the handler's. A panic
	// in the hook is recovered and logged. It is not called for results of status retry.
	OnFailure func(ctx context.Context, t Task, err error)
	// Interceptors wrap every handler; the first is the outermost.
	Interceptors []Interceptor
	// DrainTimeout bounds how long a shutdown waits for running handlers before it cancels them
	// with ErrShutdown. Zero: 20s, which leaves room for the 2s the handlers get to return and the
	// 5s deregistration inside Kubernetes' default terminationGracePeriodSeconds of 30. Negative:
	// wait without limit.
	DrainTimeout time.Duration
	// scope is the pipeline stage whose queue this worker serves, from CELLO_WORKER_NAMESPACE and
	// CELLO_WORKER_PIPELINE. Nil: unscoped.
	scope *scope
}

// Registration limits of the protocol.
const (
	minCapacity        = 1
	maxCapacity        = 1024
	maxRegisteredTasks = 64
)

// capacityEnv is injected into workers the orchestrator manages; it wins over the code so that
// the Deployment, not the image, sets the concurrency.
const capacityEnv = "CELLO_WORKER_CAPACITY"

// Scope and drain timeout injected into the workers of a managed Deployment.
const (
	scopeNamespaceEnv = "CELLO_WORKER_NAMESPACE"
	scopePipelineEnv  = "CELLO_WORKER_PIPELINE"
	drainTimeoutEnv   = "CELLO_WORKER_DRAIN_TIMEOUT_SECONDS"
)

// maxDrainTimeoutSeconds is the longest drain timeout the environment accepts: one day.
const maxDrainTimeoutSeconds = 86400

// scope is the pipeline stage whose task queue a worker serves. The orchestrator hands such a
// worker only the tasks of that queue.
type scope struct {
	namespace string
	pipeline  string
}

// resolveScope reads the scope from the environment. Neither variable set means no scope; setting
// only one is an error, as the orchestrator needs both to name a queue.
func resolveScope() (*scope, error) {
	namespace, pipeline := os.Getenv(scopeNamespaceEnv), os.Getenv(scopePipelineEnv)
	switch {
	case namespace == "" && pipeline == "":
		return nil, nil
	case namespace == "" || pipeline == "":
		return nil, errors.New("worker: CELLO_WORKER_NAMESPACE and CELLO_WORKER_PIPELINE must be set together")
	}
	return &scope{namespace: namespace, pipeline: pipeline}, nil
}

// resolveDrainTimeout applies CELLO_WORKER_DRAIN_TIMEOUT_SECONDS over the option. Managed
// Deployments set it to their pod's grace period less 10 seconds, so the drain ends before
// Kubernetes kills the pod.
func resolveDrainTimeout(option time.Duration) (time.Duration, error) {
	raw, ok := os.LookupEnv(drainTimeoutEnv)
	if !ok || raw == "" {
		return option, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > maxDrainTimeoutSeconds {
		return 0, fmt.Errorf("worker: %s=%q is not an integer from 1 to %d", drainTimeoutEnv, raw, maxDrainTimeoutSeconds)
	}
	return time.Duration(n) * time.Second, nil
}

// resolveCapacity applies CELLO_WORKER_CAPACITY over the option, defaulting to 1, and checks the
// range the orchestrator accepts at registration.
func resolveCapacity(option int) (int, error) {
	if raw, ok := os.LookupEnv(capacityEnv); ok && raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < minCapacity || n > maxCapacity {
			return 0, fmt.Errorf("worker: %s=%q is not an integer from %d to %d", capacityEnv, raw, minCapacity, maxCapacity)
		}
		return n, nil
	}
	if option == 0 {
		return minCapacity, nil
	}
	if option < minCapacity || option > maxCapacity {
		return 0, fmt.Errorf("worker: capacity %d is outside %d to %d", option, minCapacity, maxCapacity)
	}
	return option, nil
}

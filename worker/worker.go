package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"regexp"
	"slices"
	"sync"

	"github.com/cellodotdev/cello-sdk-go/internal/httpapi"
)

// ErrSessionLost reports that the orchestrator no longer knows this worker. It is the
// context.Cause of handler contexts cancelled for that reason, and what Run returns for a
// single-task worker that lost its session.
var ErrSessionLost = errors.New("worker: session lost")

// Causes of a cancelled handler context, read with context.Cause. A handler that ran past its
// deadline sees context.DeadlineExceeded.
var (
	// ErrTaskStopped: the orchestrator no longer assigns the task to this worker (run cancelled or failed, timeout).
	ErrTaskStopped = errors.New("worker: task stopped by the orchestrator")
	// ErrShutdown: the worker is shutting down and the drain timeout elapsed.
	ErrShutdown = errors.New("worker: shutdown grace period elapsed")
)

// Handler runs one task. Its output is encoded as JSON and reported as the task output; an
// error reports the task as failed. ctx ends when the session is lost or the orchestrator
// stops the task (run cancelled, timeout). Handlers must be idempotent: delivery is at-least-once.
type Handler func(ctx context.Context, t Task) (output any, err error)

// taskNamePattern is the task name grammar of the protocol, the same as a stage name.
var taskNamePattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

const maxTaskNameLength = 63

// Worker registers with the orchestrator, polls for tasks and runs their handlers.
type Worker struct {
	o   Options
	api *httpapi.Client

	mu       sync.Mutex
	handlers map[string]Handler
	limits   map[string]int // pool size of the task names registered with Limit
	regErr   error          // first Handle problem, returned by Run
	hooks    []func(ctx context.Context) error
	started  bool
}

// New resolves the options and returns a Worker. Bind handlers with Handle before calling Run.
func New(o Options) (*Worker, error) {
	base := o.BaseURL
	if base == "" {
		base = os.Getenv("CELLO_ORCHESTRATOR_URL")
	}
	if base == "" {
		return nil, errors.New("worker: CELLO_ORCHESTRATOR_URL is not set")
	}
	base, err := httpapi.ParseBaseURL(base)
	if err != nil {
		return nil, fmt.Errorf("worker: orchestrator URL: %w", err)
	}
	o.BaseURL = base

	if o.Name == "" {
		o.Name = hostName()
	}
	switch o.Lifecycle {
	case "":
		o.Lifecycle = LongRunning
	case LongRunning, SingleTask:
	default:
		return nil, fmt.Errorf("worker: unknown lifecycle %q (want %q or %q)", o.Lifecycle, LongRunning, SingleTask)
	}
	capacity, err := resolveCapacity(o.Capacity)
	if err != nil {
		return nil, err
	}
	o.Capacity = capacity
	o.Scope, err = resolveScope(o.Scope)
	if err != nil {
		return nil, err
	}
	drainTimeout, err := resolveDrainTimeout(o.DrainTimeout)
	if err != nil {
		return nil, err
	}
	o.DrainTimeout = drainTimeout
	backoff, err := resolveBackoff(o.RegisterBackoff)
	if err != nil {
		return nil, err
	}
	o.RegisterBackoff = backoff
	if o.Lifecycle == SingleTask && o.Capacity != 1 {
		return nil, errors.New("worker: single-task lifecycle requires capacity 1")
	}
	if o.HTTPClient == nil {
		o.HTTPClient = &http.Client{}
	}
	if o.RequestTimeout == 0 {
		o.RequestTimeout = defaultRequestTimeout
	}
	if o.PollTimeoutMargin == 0 {
		o.PollTimeoutMargin = defaultPollTimeoutMargin
	}
	if o.ResultRetry.MaxAttempts == 0 {
		o.ResultRetry.MaxAttempts = defaultResultAttempts
	}
	if o.ResultRetry.InitialDelay == 0 {
		o.ResultRetry.InitialDelay = defaultResultDelay
	}
	if o.DrainTimeout == 0 {
		o.DrainTimeout = defaultDrainTimeout
	}
	if o.Metrics == nil {
		o.Metrics = noopMetrics{}
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	creds, err := httpapi.ResolveCredentials(o.Credentials)
	if err != nil {
		return nil, fmt.Errorf("worker: credentials: %w", err)
	}
	o.Credentials = creds
	return &Worker{
		o:        o,
		api:      &httpapi.Client{BaseURL: base, HTTP: o.HTTPClient, Credentials: o.Credentials},
		handlers: map[string]Handler{},
		limits:   map[string]int{},
	}, nil
}

// hostName is the worker's default name: the HOSTNAME variable, which Kubernetes sets to the pod
// name, then the kernel's host name.
func hostName() string {
	if name := os.Getenv("HOSTNAME"); name != "" {
		return name
	}
	if name, err := os.Hostname(); err == nil && name != "" {
		return name
	}
	return "worker"
}

// Handle binds h to the task name. A problem with the registration (a name that breaks the
// task name grammar, a duplicate) is returned by Run before it makes any network call.
// Registering after Run started changes nothing.
func (w *Worker) Handle(name string, h Handler, opts ...HandleOption) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.started {
		w.o.Logger.Error("handler registered after Run; ignored", "task_name", name)
		return
	}
	if err := w.addHandler(name, h, opts); err != nil && w.regErr == nil {
		w.regErr = fmt.Errorf("worker: handle %q: %w", name, err)
	}
}

func (w *Worker) addHandler(name string, h Handler, opts []HandleOption) error {
	var cfg handleConfig
	for _, opt := range opts {
		opt(&cfg)
	}
	switch {
	case len(name) > maxTaskNameLength || !taskNamePattern.MatchString(name):
		return fmt.Errorf("task name must match %s and have at most %d characters", taskNamePattern, maxTaskNameLength)
	case h == nil:
		return errors.New("handler is nil")
	case cfg.limited && w.o.Lifecycle == SingleTask:
		return errors.New("limits do not apply to the single-task lifecycle, which has capacity 1")
	case cfg.limited && (cfg.limit < minCapacity || cfg.limit > maxCapacity):
		return fmt.Errorf("limit %d is outside %d to %d", cfg.limit, minCapacity, maxCapacity)
	}
	if _, dup := w.handlers[name]; dup {
		return errors.New("a handler is already registered for this task name")
	}
	w.handlers[name] = h
	if cfg.limited {
		w.limits[name] = cfg.limit
	}
	return nil
}

// OnShutdown registers cleanup to run when Run stops: after every task has finished or been
// cancelled and the worker deregistered, whether Run returns nil or an error, including a
// rejected registration. Hooks run once, in the order registered, with a context that is not
// cancelled by the shutdown. A hook that returns an error or panics is logged and the next one
// still runs. Registering after Run started changes nothing.
func (w *Worker) OnShutdown(cleanup func(ctx context.Context) error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.started {
		w.o.Logger.Error("shutdown hook registered after Run; ignored")
		return
	}
	if cleanup == nil {
		if w.regErr == nil {
			w.regErr = errors.New("worker: OnShutdown: cleanup is nil")
		}
		return
	}
	w.hooks = append(w.hooks, cleanup)
}

// runShutdownHooks runs the hooks in order. The caller's ctx may be cancelled, as it is on a
// graceful shutdown, which is when cleanup matters most.
func (w *Worker) runShutdownHooks(ctx context.Context, hooks []func(ctx context.Context) error) {
	ctx = context.WithoutCancel(ctx)
	for _, hook := range hooks {
		w.runShutdownHook(ctx, hook)
	}
}

func (w *Worker) runShutdownHook(ctx context.Context, hook func(ctx context.Context) error) {
	defer func() {
		if r := recover(); r != nil {
			w.o.Logger.ErrorContext(ctx, "shutdown hook panicked", "panic", fmt.Sprint(r))
		}
	}()
	if err := hook(ctx); err != nil {
		w.o.Logger.ErrorContext(ctx, "shutdown hook failed", "error", err)
	}
}

// HandleOption changes how a handler is registered.
type HandleOption func(*handleConfig)

type handleConfig struct {
	limit   int
	limited bool
}

// Limit gives the task name a pool of its own: at most n tasks of this name run at once, however
// much of the worker's Capacity is free. n must be 1 to 1024. See the package documentation on
// how the capacity of the worker and the limits of its tasks combine.
func Limit(n int) HandleOption {
	return func(c *handleConfig) { c.limit, c.limited = n, true }
}

// Run serves tasks until ctx ends (graceful shutdown, returns nil), a fatal protocol error occurs,
// or, in the single-task lifecycle, the session is lost. A long-running worker registers again
// after losing its session. Run can be called once.
func (w *Worker) Run(ctx context.Context) error {
	w.mu.Lock()
	switch {
	case w.started:
		w.mu.Unlock()
		return errors.New("worker: Run called twice")
	case w.regErr != nil:
		w.mu.Unlock()
		return w.regErr
	case len(w.handlers) == 0:
		w.mu.Unlock()
		return errors.New("worker: no handlers registered")
	}
	w.started = true
	hooks := slices.Clone(w.hooks)
	w.mu.Unlock()
	defer w.runShutdownHooks(ctx, hooks)

	pools, err := w.pools()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errs := make([]error, len(pools))
	var wg sync.WaitGroup
	for i, p := range pools {
		wg.Go(func() {
			errs[i] = p.run(ctx)
			if errs[i] != nil {
				cancel() // a failed pool brings the others down
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// pool is one registration: a set of task names served up to a capacity.
type pool struct {
	w        *Worker
	tasks    []string // sorted
	capacity int
}

// pools groups the handlers into registrations.
func (w *Worker) pools() ([]*pool, error) {
	names := make([]string, 0, len(w.handlers))
	for name := range w.handlers {
		names = append(names, name)
	}
	slices.Sort(names)

	var shared []string
	var limited []*pool
	for _, name := range names {
		if n, ok := w.limits[name]; ok {
			limited = append(limited, &pool{w: w, tasks: []string{name}, capacity: n})
			continue
		}
		shared = append(shared, name)
	}
	if len(shared) > maxRegisteredTasks {
		return nil, fmt.Errorf("worker: %d task names share one registration, at most %d fit; give some of them a Limit", len(shared), maxRegisteredTasks)
	}
	if len(shared) == 0 {
		return limited, nil
	}
	return append([]*pool{{w: w, tasks: shared, capacity: w.o.Capacity}}, limited...), nil
}

// run keeps one registration alive; a long-running worker registers again after losing its session.
func (p *pool) run(ctx context.Context) error {
	for {
		err := p.session(ctx)
		if !errors.Is(err, ErrSessionLost) || p.w.o.Lifecycle == SingleTask {
			return err
		}
		p.w.o.Logger.WarnContext(ctx, "session lost; registering again")
	}
}

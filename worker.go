package pgqueue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sort"
	"sync"
	"time"
)

// HandlerFunc processes a single claimed job.
// Returning nil marks the job done.
// Returning Defer(...) re-queues without spending an attempt.
// Returning Reschedule(...) resets attempts and updates payload/runAt.
// Returning DeadLetter(err) immediately moves the job to dead-letter ("failed").
// Returning any other error triggers retry with backoff until MaxAttempts.
type HandlerFunc func(ctx context.Context, job Job) error

// DeadLetterHook is invoked whenever a job transitions to dead-letter ("failed").
type DeadLetterHook func(ctx context.Context, job Job, cause error)

// WorkerConfig configures a Worker pool.
type WorkerConfig struct {
	// Concurrency bounds simultaneous in-flight job goroutines (default 4).
	Concurrency int
	// BatchSize sets how many jobs are claimed per poll (defaults to Concurrency).
	BatchSize int
	// PollInterval controls how often Start polls when the queue is idle (default 2s).
	PollInterval time.Duration
	// StaleLockDuration controls abandoned lock reclaim threshold (default 10m).
	StaleLockDuration time.Duration
	// ShutdownTimeout caps how long Start waits for in-flight jobs after ctx cancellation (default 30s).
	ShutdownTimeout time.Duration
	// Backoff computes retry delays after failure (defaults to ExponentialBackoff(5s, 30m)).
	Backoff BackoffFunc
	// Types optionally restricts which job types this worker claims. When empty,
	// if explicit handlers are registered without a default handler, the worker
	// automatically filters to registered handler types.
	Types []string
	// Logger overrides slog.Default().
	Logger *slog.Logger
	// Clock overrides time.Now for deterministic tests.
	Clock func() time.Time
}

// Worker claims jobs from a Store and dispatches them to registered handlers
// across a bounded goroutine pool with graceful shutdown.
type Worker struct {
	store Store
	cfg   WorkerConfig

	mu             sync.RWMutex
	handlers       map[string]HandlerFunc
	defaultHandler HandlerFunc
	onDeadLetter   DeadLetterHook
}

// NewWorker creates a Worker backed by store.
func NewWorker(store Store, cfg WorkerConfig) *Worker {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = DefaultConcurrency
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = cfg.Concurrency
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if cfg.StaleLockDuration <= 0 {
		cfg.StaleLockDuration = DefaultStaleLockDuration
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = DefaultShutdownTimeout
	}
	if cfg.Backoff == nil {
		cfg.Backoff = ExponentialBackoff(DefaultBackoffBase, DefaultBackoffMax)
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Clock == nil {
		cfg.Clock = func() time.Time { return time.Now().UTC() }
	}
	return &Worker{
		store:    store,
		cfg:      cfg,
		handlers: make(map[string]HandlerFunc),
	}
}

// Handle registers fn for jobType.
func (w *Worker) Handle(jobType string, fn HandlerFunc) *Worker {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.handlers[jobType] = fn
	return w
}

// HandleDefault registers a fallback handler for job types without a dedicated handler.
func (w *Worker) HandleDefault(fn HandlerFunc) *Worker {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.defaultHandler = fn
	return w
}

// OnDeadLetter registers a callback invoked whenever a job enters dead-letter ("failed").
func (w *Worker) OnDeadLetter(fn DeadLetterHook) *Worker {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.onDeadLetter = fn
	return w
}

// Store returns the underlying queue Store.
func (w *Worker) Store() Store { return w.store }

// Config returns the effective WorkerConfig.
func (w *Worker) Config() WorkerConfig { return w.cfg }

func (w *Worker) claimTypes() []string {
	if len(w.cfg.Types) > 0 {
		out := make([]string, len(w.cfg.Types))
		copy(out, w.cfg.Types)
		return out
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.defaultHandler != nil || len(w.handlers) == 0 {
		return nil
	}
	types := make([]string, 0, len(w.handlers))
	for t := range w.handlers {
		types = append(types, t)
	}
	sort.Strings(types)
	return types
}

func (w *Worker) lookupHandler(jobType string) HandlerFunc {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if h, ok := w.handlers[jobType]; ok {
		return h
	}
	return w.defaultHandler
}

func (w *Worker) deadLetterHook() DeadLetterHook {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.onDeadLetter
}

// RunOnce claims up to BatchSize due jobs and executes them concurrently up to
// Concurrency, returning the number of jobs processed.
func (w *Worker) RunOnce(ctx context.Context) (int, error) {
	if w.store == nil {
		return 0, errors.New("pgqueue: worker store is nil")
	}
	jobs, err := w.store.Claim(ctx, ClaimOptions{
		Types:             w.claimTypes(),
		Limit:             w.cfg.BatchSize,
		Now:               w.cfg.Clock(),
		StaleLockDuration: w.cfg.StaleLockDuration,
	})
	if err != nil {
		return 0, err
	}
	if len(jobs) == 0 {
		return 0, nil
	}

	sem := make(chan struct{}, w.cfg.Concurrency)
	var wg sync.WaitGroup
	for _, job := range jobs {
		sem <- struct{}{}
		wg.Add(1)
		go func(j Job) {
			defer wg.Done()
			defer func() { <-sem }()
			w.executeJob(ctx, j)
		}(job)
	}
	wg.Wait()
	return len(jobs), nil
}

// Drain repeatedly runs RunOnce until no due jobs remain or maxTicks is reached.
func (w *Worker) Drain(ctx context.Context, maxTicks int) (int, error) {
	if maxTicks <= 0 {
		maxTicks = 100
	}
	total := 0
	for i := 0; i < maxTicks; i++ {
		if ctx.Err() != nil {
			return total, ctx.Err()
		}
		n, err := w.RunOnce(ctx)
		if err != nil {
			return total, err
		}
		total += n
		if n == 0 {
			break
		}
	}
	return total, nil
}

// Start runs a graceful worker pool polling until ctx is canceled.
// When ctx is canceled, Start stops claiming new jobs and waits for all
// in-flight job goroutines to finish (up to ShutdownTimeout).
func (w *Worker) Start(ctx context.Context) error {
	if w.store == nil {
		return errors.New("pgqueue: worker store is nil")
	}

	sem := make(chan struct{}, w.cfg.Concurrency)
	var wg sync.WaitGroup

	claimAndDispatch := func() (int, error) {
		available := w.cfg.Concurrency - len(sem)
		if available <= 0 {
			return 0, nil
		}
		limit := w.cfg.BatchSize
		if limit > available {
			limit = available
		}
		jobs, err := w.store.Claim(ctx, ClaimOptions{
			Types:             w.claimTypes(),
			Limit:             limit,
			Now:               w.cfg.Clock(),
			StaleLockDuration: w.cfg.StaleLockDuration,
		})
		if err != nil {
			return 0, err
		}
		for _, job := range jobs {
			sem <- struct{}{}
			wg.Add(1)
			go func(j Job) {
				defer wg.Done()
				defer func() { <-sem }()
				w.executeJob(ctx, j)
			}(job)
		}
		return len(jobs), nil
	}

	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()

	for {
		if ctx.Err() != nil {
			break
		}
		n, err := claimAndDispatch()
		if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			w.cfg.Logger.Error("pgqueue: claim failed", "error", err)
		}
		// Immediately poll again while queue is saturated and slots remain.
		if err == nil && n > 0 && len(sem) < w.cfg.Concurrency {
			continue
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}

	// Graceful shutdown: wait for in-flight handlers up to ShutdownTimeout.
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	timer := time.NewTimer(w.cfg.ShutdownTimeout)
	defer timer.Stop()
	select {
	case <-done:
		return nil
	case <-timer.C:
		return context.DeadlineExceeded
	}
}

func (w *Worker) executeJob(ctx context.Context, job Job) {
	handler := w.lookupHandler(job.Type)
	var runErr error
	if handler == nil {
		runErr = DeadLetter(fmt.Errorf("%w: %q", ErrNoHandler, job.Type))
	} else {
		runErr = w.invokeSafely(ctx, handler, job)
	}

	// Use a detached context bounded by ShutdownTimeout so state persistence
	// succeeds cleanly even if the worker context was canceled mid-job.
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.cfg.ShutdownTimeout)
	defer cancel()

	now := w.cfg.Clock().UTC()
	if runErr == nil {
		if err := w.store.Complete(persistCtx, job, now); err != nil {
			w.cfg.Logger.Error("pgqueue: complete job failed", "jobId", job.ID, "type", job.Type, "error", err)
		}
		return
	}

	var deferErr *DeferError
	if errors.As(runErr, &deferErr) {
		until := deferErr.Until
		if until.IsZero() {
			until = now.Add(w.cfg.PollInterval)
		}
		if err := w.store.Defer(persistCtx, job, until, now); err != nil {
			w.cfg.Logger.Error("pgqueue: defer job failed", "jobId", job.ID, "type", job.Type, "error", err)
		}
		return
	}

	var reschedErr *RescheduleError
	if errors.As(runErr, &reschedErr) {
		until := reschedErr.Until
		if until.IsZero() {
			until = now
		}
		if err := w.store.Reschedule(persistCtx, job, until, reschedErr.Payload, now); err != nil {
			w.cfg.Logger.Error("pgqueue: reschedule job failed", "jobId", job.ID, "type", job.Type, "error", err)
		}
		return
	}

	var dlErr *DeadLetterError
	forceDL := errors.As(runErr, &dlErr)
	delay := w.cfg.Backoff(job.Attempts)
	nextRunAt := now.Add(delay)

	deadLettered, err := w.store.Fail(persistCtx, job, runErr.Error(), now, nextRunAt, forceDL)
	if err != nil {
		w.cfg.Logger.Error("pgqueue: fail job failed", "jobId", job.ID, "type", job.Type, "error", err)
		return
	}
	if deadLettered {
		if hook := w.deadLetterHook(); hook != nil {
			hook(persistCtx, job, runErr)
		}
	}
}

func (w *Worker) invokeSafely(ctx context.Context, handler HandlerFunc, job Job) (err error) {
	defer func() {
		if r := recover(); r != nil {
			w.cfg.Logger.Error("pgqueue: job handler panicked",
				"jobId", job.ID,
				"type", job.Type,
				"panic", fmt.Sprint(r),
				"stack", string(debug.Stack()),
			)
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return handler(ctx, job)
}

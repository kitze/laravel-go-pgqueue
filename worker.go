package pgqueue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"slices"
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
	// LeaseRenewInterval controls how often active job leases are renewed while a
	// handler runs when the Store implements LeaseRenewer. Zero defaults to
	// StaleLockDuration / 3; a negative value disables automatic lease renewal.
	LeaseRenewInterval time.Duration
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
	store    Store
	cfg      WorkerConfig
	sem      chan struct{}
	slotFree chan struct{}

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
	if cfg.LeaseRenewInterval == 0 {
		d := cfg.StaleLockDuration / 3
		if d < time.Millisecond {
			d = time.Millisecond
		}
		cfg.LeaseRenewInterval = d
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
	cfg.Types = slices.Clone(cfg.Types)
	return &Worker{
		store:    store,
		cfg:      cfg,
		sem:      make(chan struct{}, cfg.Concurrency),
		slotFree: make(chan struct{}, 1),
		handlers: make(map[string]HandlerFunc),
	}
}

// Handle registers fn for jobType. Passing a nil handler removes any existing
// handler for jobType rather than registering an unusable entry.
func (w *Worker) Handle(jobType string, fn HandlerFunc) *Worker {
	w.mu.Lock()
	defer w.mu.Unlock()
	if fn == nil {
		delete(w.handlers, jobType)
		return w
	}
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

// Config returns a defensive copy of the effective WorkerConfig.
func (w *Worker) Config() WorkerConfig {
	cfg := w.cfg
	cfg.Types = slices.Clone(w.cfg.Types)
	return cfg
}

func (w *Worker) resolveClaimTypes() ([]string, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()

	if w.defaultHandler == nil && len(w.handlers) == 0 {
		return nil, ErrNoHandlers
	}
	if len(w.cfg.Types) > 0 {
		if w.defaultHandler == nil {
			for _, t := range w.cfg.Types {
				if _, ok := w.handlers[t]; !ok {
					return nil, fmt.Errorf("%w: %q", ErrNoHandler, t)
				}
			}
		}
		return slices.Clone(w.cfg.Types), nil
	}
	if w.defaultHandler != nil {
		return nil, nil
	}
	types := make([]string, 0, len(w.handlers))
	for t := range w.handlers {
		types = append(types, t)
	}
	sort.Strings(types)
	return types, nil
}

func (w *Worker) tryAcquireSlots(maxSlots int) int {
	acquired := 0
	for acquired < maxSlots {
		select {
		case w.sem <- struct{}{}:
			acquired++
		default:
			return acquired
		}
	}
	return acquired
}

func (w *Worker) acquireAtLeastOneSlot(ctx context.Context, maxSlots int) (int, error) {
	if maxSlots <= 0 {
		return 0, nil
	}
	if n := w.tryAcquireSlots(maxSlots); n > 0 {
		return n, nil
	}
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	case w.sem <- struct{}{}:
		return 1 + w.tryAcquireSlots(maxSlots-1), nil
	}
}

func (w *Worker) releaseUnusedSlots(n int) {
	for i := 0; i < n; i++ {
		<-w.sem
	}
}

func (w *Worker) releaseSlot() {
	<-w.sem
	select {
	case w.slotFree <- struct{}{}:
	default:
	}
}

func (w *Worker) releaseUnstartedJobs(ctx context.Context, jobs []Job) error {
	if len(jobs) == 0 {
		return nil
	}
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.cfg.ShutdownTimeout)
	defer cancel()
	now := w.cfg.Clock().UTC()
	var errs []error
	for _, job := range jobs {
		until := job.RunAt
		if until.IsZero() {
			until = now
		}
		if err := w.store.Defer(persistCtx, job, until, now); err != nil && !errors.Is(err, ErrLeaseLost) {
			w.cfg.Logger.Error("pgqueue: return unstarted job failed", "jobId", job.ID, "type", job.Type, "error", err)
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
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

// RunOnce claims up to BatchSize due jobs in bounded waves matching available
// Worker concurrency slots, returning the number of jobs dispatched and any
// claim or state-persistence errors.
func (w *Worker) RunOnce(ctx context.Context) (int, error) {
	if w.store == nil {
		return 0, errors.New("pgqueue: worker store is nil")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if _, err := w.resolveClaimTypes(); err != nil {
		return 0, err
	}

	var wg sync.WaitGroup
	var errMu sync.Mutex
	var errs []error
	addErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		errs = append(errs, err)
		errMu.Unlock()
	}

	processed := 0
	remaining := w.cfg.BatchSize

	for remaining > 0 {
		if err := ctx.Err(); err != nil {
			addErr(err)
			break
		}
		types, err := w.resolveClaimTypes()
		if err != nil {
			addErr(err)
			break
		}

		want := remaining
		if want > w.cfg.Concurrency {
			want = w.cfg.Concurrency
		}
		reserved, err := w.acquireAtLeastOneSlot(ctx, want)
		if err != nil {
			addErr(err)
			break
		}
		if err := ctx.Err(); err != nil {
			w.releaseUnusedSlots(reserved)
			addErr(err)
			break
		}

		jobs, err := w.store.Claim(ctx, ClaimOptions{
			Types:             types,
			Limit:             reserved,
			Now:               w.cfg.Clock(),
			StaleLockDuration: w.cfg.StaleLockDuration,
		})
		if err != nil {
			w.releaseUnusedSlots(reserved)
			addErr(err)
			break
		}
		if len(jobs) < reserved {
			w.releaseUnusedSlots(reserved - len(jobs))
		}
		if len(jobs) == 0 {
			break
		}
		if err := ctx.Err(); err != nil {
			addErr(w.releaseUnstartedJobs(ctx, jobs))
			w.releaseUnusedSlots(len(jobs))
			addErr(err)
			break
		}

		for _, job := range jobs {
			processed++
			wg.Add(1)
			go func(j Job) {
				defer wg.Done()
				defer w.releaseSlot()
				if err := w.executeJob(ctx, j); err != nil {
					addErr(err)
				}
			}(job)
		}

		remaining -= len(jobs)
		if len(jobs) < reserved {
			break
		}
	}

	wg.Wait()
	return processed, errors.Join(errs...)
}

// Drain repeatedly runs RunOnce until an empty claim is observed or maxTicks is
// reached. If maxTicks is exhausted without observing an empty queue, Drain
// returns the total jobs processed along with ErrDrainLimitReached.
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
		total += n
		if err != nil {
			return total, err
		}
		if n == 0 {
			return total, nil
		}
	}
	return total, ErrDrainLimitReached
}

// Start runs a graceful worker pool polling until ctx is canceled.
// When ctx is canceled, Start stops claiming new jobs and waits for all
// in-flight job goroutines to finish (up to ShutdownTimeout).
func (w *Worker) Start(ctx context.Context) error {
	if w.store == nil {
		return errors.New("pgqueue: worker store is nil")
	}
	if _, err := w.resolveClaimTypes(); err != nil {
		return err
	}

	var wg sync.WaitGroup
	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()

	maxClaim := w.cfg.BatchSize
	if maxClaim > w.cfg.Concurrency {
		maxClaim = w.cfg.Concurrency
	}

	for {
		if ctx.Err() != nil {
			break
		}

		reserved := w.tryAcquireSlots(maxClaim)
		if reserved == 0 {
			select {
			case <-ctx.Done():
			case <-w.slotFree:
			}
			continue
		}

		types, err := w.resolveClaimTypes()
		if err != nil {
			w.releaseUnusedSlots(reserved)
			w.cfg.Logger.Error("pgqueue: worker configuration invalid", "error", err)
			select {
			case <-ctx.Done():
			case <-ticker.C:
			}
			continue
		}

		jobs, err := w.store.Claim(ctx, ClaimOptions{
			Types:             types,
			Limit:             reserved,
			Now:               w.cfg.Clock(),
			StaleLockDuration: w.cfg.StaleLockDuration,
		})
		if err != nil {
			w.releaseUnusedSlots(reserved)
			if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				w.cfg.Logger.Error("pgqueue: claim failed", "error", err)
			}
			select {
			case <-ctx.Done():
			case <-ticker.C:
			}
			continue
		}

		if len(jobs) < reserved {
			w.releaseUnusedSlots(reserved - len(jobs))
		}

		if ctx.Err() != nil {
			if len(jobs) > 0 {
				_ = w.releaseUnstartedJobs(ctx, jobs)
				w.releaseUnusedSlots(len(jobs))
			}
			break
		}

		for _, job := range jobs {
			wg.Add(1)
			go func(j Job) {
				defer wg.Done()
				defer w.releaseSlot()
				_ = w.executeJob(ctx, j)
			}(job)
		}

		// When a full wave was claimed, loop immediately so saturated queues
		// continue draining (or wait on slotFree) without sleeping PollInterval.
		if len(jobs) == reserved {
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

func (w *Worker) executeJob(ctx context.Context, job Job) error {
	handler := w.lookupHandler(job.Type)
	var runErr error
	if handler == nil {
		runErr = DeadLetter(fmt.Errorf("%w: %q", ErrNoHandler, job.Type))
	} else {
		handlerCtx, cancelHandler := context.WithCancel(ctx)
		defer cancelHandler()

		var renewWg sync.WaitGroup
		var stopRenew func()
		if renewer, ok := w.store.(LeaseRenewer); ok && w.cfg.LeaseRenewInterval > 0 {
			renewParentCtx, cancelRenewParent := context.WithCancel(context.WithoutCancel(ctx))
			stopCh := make(chan struct{})
			stopRenew = func() {
				cancelRenewParent()
				close(stopCh)
				renewWg.Wait()
			}
			renewTimeout := w.cfg.LeaseRenewInterval
			if renewTimeout < time.Second {
				renewTimeout = time.Second
			}
			if renewTimeout > w.cfg.ShutdownTimeout {
				renewTimeout = w.cfg.ShutdownTimeout
			}

			renewWg.Add(1)
			go func() {
				defer renewWg.Done()
				ticker := time.NewTicker(w.cfg.LeaseRenewInterval)
				defer ticker.Stop()
				for {
					select {
					case <-stopCh:
						return
					case <-handlerCtx.Done():
						return
					case <-ticker.C:
						callCtx, cancelCall := context.WithTimeout(renewParentCtx, renewTimeout)
						_, err := renewer.Renew(callCtx, job, w.cfg.Clock().UTC())
						cancelCall()
						if errors.Is(err, ErrLeaseLost) {
							w.cfg.Logger.Warn("pgqueue: job lease lost during execution; canceling handler",
								"jobId", job.ID,
								"type", job.Type,
							)
							cancelHandler()
							return
						}
						if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
							w.cfg.Logger.Error("pgqueue: renew job lease failed",
								"jobId", job.ID,
								"type", job.Type,
								"error", err,
							)
						}
					}
				}
			}()
		}

		runErr = w.invokeSafely(handlerCtx, handler, job)
		if stopRenew != nil {
			stopRenew()
		}
	}

	// Use a detached context bounded by ShutdownTimeout so state persistence
	// succeeds cleanly even if the worker context was canceled mid-job.
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.cfg.ShutdownTimeout)
	defer cancel()

	now := w.cfg.Clock().UTC()
	if runErr == nil {
		if err := w.store.Complete(persistCtx, job, now); err != nil {
			w.cfg.Logger.Error("pgqueue: complete job failed", "jobId", job.ID, "type", job.Type, "error", err)
			return err
		}
		return nil
	}

	var dlErr *DeadLetterError
	forceDL := errors.As(runErr, &dlErr) && dlErr != nil

	if !forceDL {
		var deferErr *DeferError
		if errors.As(runErr, &deferErr) && deferErr != nil {
			until := deferErr.Until
			if until.IsZero() {
				until = now.Add(w.cfg.PollInterval)
			}
			if err := w.store.Defer(persistCtx, job, until, now); err != nil {
				w.cfg.Logger.Error("pgqueue: defer job failed", "jobId", job.ID, "type", job.Type, "error", err)
				return err
			}
			return nil
		}

		var reschedErr *RescheduleError
		if errors.As(runErr, &reschedErr) && reschedErr != nil {
			until := reschedErr.Until
			if until.IsZero() {
				until = now
			}
			if err := w.store.Reschedule(persistCtx, job, until, reschedErr.Payload, now); err != nil {
				w.cfg.Logger.Error("pgqueue: reschedule job failed", "jobId", job.ID, "type", job.Type, "error", err)
				return err
			}
			return nil
		}
	}

	var nextRunAt time.Time
	if !forceDL && job.Attempts < job.MaxAttempts {
		delay := w.computeBackoff(job)
		nextRunAt = now.Add(delay)
	}

	deadLettered, err := w.store.Fail(persistCtx, job, runErr.Error(), now, nextRunAt, forceDL)
	if err != nil {
		w.cfg.Logger.Error("pgqueue: fail job failed", "jobId", job.ID, "type", job.Type, "error", err)
		return err
	}
	if deadLettered {
		if hook := w.deadLetterHook(); hook != nil {
			w.invokeDeadLetterHook(persistCtx, hook, job, runErr)
		}
	}
	return nil
}

func (w *Worker) computeBackoff(job Job) (delay time.Duration) {
	defer func() {
		if r := recover(); r != nil {
			w.cfg.Logger.Error("pgqueue: backoff function panicked; using default backoff",
				"jobId", job.ID,
				"type", job.Type,
				"panic", fmt.Sprint(r),
				"stack", string(debug.Stack()),
			)
			delay = ExponentialBackoff(DefaultBackoffBase, DefaultBackoffMax)(job.Attempts)
		}
		if delay < 0 {
			delay = 0
		}
	}()
	return w.cfg.Backoff(job.Attempts)
}

func (w *Worker) invokeDeadLetterHook(ctx context.Context, hook DeadLetterHook, job Job, cause error) {
	defer func() {
		if r := recover(); r != nil {
			w.cfg.Logger.Error("pgqueue: dead-letter hook panicked",
				"jobId", job.ID,
				"type", job.Type,
				"panic", fmt.Sprint(r),
				"stack", string(debug.Stack()),
			)
		}
	}()
	hook(ctx, job, cause)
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

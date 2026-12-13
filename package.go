package pgqueue

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	laravel "go.laravel.com"
	"go.laravel.com/console"
)

// Config configures the Laravel for Go pgqueue package.
type Config struct {
	// Pool backs the default PostgresStore when Store is nil.
	Pool *pgxpool.Pool
	// Store optionally supplies a custom Store (e.g., MemoryStore in tests).
	Store Store
	// AllowMemoryStore explicitly opts into a process-local MemoryStore when
	// neither Store nor Pool is configured (e.g. in tests or single-process dev).
	AllowMemoryStore bool
	// TableName overrides DefaultTableName ("jobs") for PostgresStore.
	TableName string
	// Concurrency overrides DefaultConcurrency (4).
	Concurrency int
	// BatchSize overrides batch claim size (defaults to Concurrency).
	BatchSize int
	// PollInterval overrides DefaultPollInterval (2s).
	PollInterval time.Duration
	// StaleLockDuration overrides DefaultStaleLockDuration (10m).
	StaleLockDuration time.Duration
	// LeaseRenewInterval overrides active lease renewal interval (defaults to StaleLockDuration / 3).
	LeaseRenewInterval time.Duration
	// ShutdownTimeout overrides DefaultShutdownTimeout (30s).
	ShutdownTimeout time.Duration
	// Backoff overrides the default ExponentialBackoff(5s, 30m).
	Backoff BackoffFunc
	// Types optionally restricts which job types the worker claims.
	Types []string
	// RegisterTick registers a Laravel Tick that periodically runs Worker.RunOnce
	// inside the serve process (useful for single-container deployments).
	RegisterTick bool
	// TickInterval overrides PollInterval for the registered Laravel Tick.
	TickInterval time.Duration
	// RegisterHandlers is invoked during Register so applications can bind
	// job handlers onto the package's *Worker.
	RegisterHandlers func(w *Worker)
	// Logger overrides slog.Default().
	Logger *slog.Logger
	// Clock overrides time.Now for deterministic tests.
	Clock func() time.Time
}

// Package is the Laravel for Go service provider for pgqueue.
type Package struct {
	configure []func(*Config)
	cfg       Config
	store     Store
	worker    *Worker
}

// New creates a new pgqueue Laravel for Go package.
func New(configure ...func(*Config)) *Package {
	return &Package{configure: configure}
}

// Register installs pgqueue into a Laravel for Go application, wiring the
// Store, Worker, optional polling Tick, and Artisan CLI commands
// (`pgqueue:work`, `pgqueue:status`).
func (p *Package) Register(app *laravel.Registrar) error {
	env := app.Env()
	cfg := Config{
		AllowMemoryStore:   env.Bool("PGQUEUE_ALLOW_MEMORY", false),
		TableName:          env.String("PGQUEUE_TABLE", DefaultTableName),
		Concurrency:        env.Int("PGQUEUE_CONCURRENCY", DefaultConcurrency),
		BatchSize:          env.Int("PGQUEUE_BATCH_SIZE", 0),
		PollInterval:       parseDurationEnv(env.String("PGQUEUE_POLL_INTERVAL", ""), DefaultPollInterval),
		StaleLockDuration:  parseDurationEnv(env.String("PGQUEUE_STALE_LOCK", ""), DefaultStaleLockDuration),
		LeaseRenewInterval: parseDurationEnv(env.String("PGQUEUE_LEASE_RENEW_INTERVAL", ""), 0),
		ShutdownTimeout:    parseDurationEnv(env.String("PGQUEUE_SHUTDOWN_TIMEOUT", ""), DefaultShutdownTimeout),
		RegisterTick:       env.Bool("PGQUEUE_REGISTER_TICK", false),
	}
	for _, fn := range p.configure {
		if fn != nil {
			fn(&cfg)
		}
	}
	cfg.Types = slices.Clone(cfg.Types)

	var store Store
	switch {
	case cfg.Store != nil:
		store = cfg.Store
	case cfg.Pool != nil:
		pgStore, err := NewPostgresStore(cfg.Pool, WithTableName(cfg.TableName), WithClock(cfg.Clock))
		if err != nil {
			return err
		}
		store = pgStore
	case cfg.AllowMemoryStore:
		store = NewMemoryStore(WithMemoryClock(cfg.Clock))
	default:
		return ErrStoreNotConfigured
	}

	worker := NewWorker(store, WorkerConfig{
		Concurrency:        cfg.Concurrency,
		BatchSize:          cfg.BatchSize,
		PollInterval:       cfg.PollInterval,
		StaleLockDuration:  cfg.StaleLockDuration,
		LeaseRenewInterval: cfg.LeaseRenewInterval,
		ShutdownTimeout:    cfg.ShutdownTimeout,
		Backoff:            cfg.Backoff,
		Types:              cfg.Types,
		Logger:             cfg.Logger,
		Clock:              cfg.Clock,
	})
	if cfg.RegisterHandlers != nil {
		cfg.RegisterHandlers(worker)
	}

	p.cfg = cfg
	p.store = store
	p.worker = worker

	app.Services(p)
	app.Services(store)
	app.Services(worker)
	app.Commands(
		&workCommand{pkg: p},
		&statusCommand{pkg: p},
	)

	if cfg.RegisterTick {
		every := cfg.TickInterval
		if every <= 0 {
			every = worker.Config().PollInterval
		}
		app.Ticks(laravel.Tick{
			Name:  "pgqueue:poll",
			Every: every,
			Run: func(ctx context.Context) error {
				_, err := worker.RunOnce(ctx)
				return err
			},
		})
	}
	return nil
}

// Store returns the active queue Store.
func (p *Package) Store() Store { return p.store }

// Worker returns the configured queue *Worker.
func (p *Package) Worker() *Worker { return p.worker }

// Config returns a defensive copy of the active package Config.
func (p *Package) Config() Config {
	cfg := p.cfg
	cfg.Types = slices.Clone(p.cfg.Types)
	return cfg
}

// From returns the registered *Package from ctx.
func From(ctx context.Context) *Package {
	return laravel.ServicesOf[*Package](ctx)
}

// StoreFrom returns the registered Store from ctx.
func StoreFrom(ctx context.Context) Store {
	return laravel.ServicesOf[Store](ctx)
}

// WorkerFrom returns the registered *Worker from ctx.
func WorkerFrom(ctx context.Context) *Worker {
	return laravel.ServicesOf[*Worker](ctx)
}

func parseDurationEnv(raw string, fallback time.Duration) time.Duration {
	if s := strings.TrimSpace(raw); s != "" {
		if d, err := time.ParseDuration(s); err == nil && d > 0 {
			return d
		}
	}
	return fallback
}

type workCommand struct {
	pkg         *Package
	once        bool
	drain       bool
	concurrency int
	poll        time.Duration
}

func (*workCommand) Name() string { return "pgqueue:work" }
func (*workCommand) Description() string {
	return "Run the PostgreSQL SKIP LOCKED background job worker"
}
func (*workCommand) LongRunning() bool { return true }

func (cmd *workCommand) Flags(flags *flag.FlagSet) {
	flags.BoolVar(&cmd.once, "once", false, "Claim and execute a single batch of due jobs then exit")
	flags.BoolVar(&cmd.drain, "drain", false, "Drain all currently due jobs then exit")
	flags.IntVar(&cmd.concurrency, "concurrency", 0, "Override worker goroutine concurrency")
	flags.DurationVar(&cmd.poll, "poll", 0, "Override idle poll interval (e.g. 2s)")
}

func (cmd *workCommand) buildWorker() *Worker {
	w := cmd.pkg.Worker()
	if cmd.concurrency > 0 || cmd.poll > 0 {
		cfg := w.Config()
		if cmd.concurrency > 0 {
			cfg.Concurrency = cmd.concurrency
			if cmd.pkg.Config().BatchSize <= 0 {
				cfg.BatchSize = cmd.concurrency
			}
		}
		if cmd.poll > 0 {
			cfg.PollInterval = cmd.poll
		}
		custom := NewWorker(w.Store(), cfg)
		w.mu.RLock()
		for k, h := range w.handlers {
			custom.handlers[k] = h
		}
		custom.defaultHandler = w.defaultHandler
		custom.onDeadLetter = w.onDeadLetter
		w.mu.RUnlock()
		w = custom
	}
	return w
}

func storeBackendName(store Store) string {
	switch store.(type) {
	case *PostgresStore:
		return "postgres"
	case *MemoryStore:
		return "memory (process-local)"
	default:
		return "custom"
	}
}

func (cmd *workCommand) Run(ctx context.Context, c *console.Console) error {
	w := cmd.buildWorker()
	if cmd.once {
		n, err := w.RunOnce(ctx)
		if err != nil {
			return err
		}
		c.Successf("Processed %d job(s).", n)
		return nil
	}
	if cmd.drain {
		n, err := w.Drain(ctx, 1000)
		if err != nil {
			if errors.Is(err, ErrDrainLimitReached) {
				c.Infof("Processed %d job(s) before reaching drain limit.", n)
			}
			return err
		}
		c.Successf("Drained %d job(s).", n)
		return nil
	}
	if _, isMem := w.Store().(*MemoryStore); isMem && !cmd.pkg.Config().AllowMemoryStore {
		return errors.New("pgqueue: refusing to run standalone pgqueue:work against process-local MemoryStore without AllowMemoryStore")
	}
	c.Infof("Starting pgqueue worker (backend=%s, concurrency=%d, poll=%s)...",
		storeBackendName(w.Store()), w.Config().Concurrency, w.Config().PollInterval)
	return w.Start(ctx)
}

type statusCommand struct {
	pkg *Package
}

func (*statusCommand) Name() string { return "pgqueue:status" }
func (*statusCommand) Description() string {
	return "Show PostgreSQL job queue counts grouped by type and status"
}

func (cmd *statusCommand) Run(ctx context.Context, c *console.Console) error {
	rows, err := cmd.pkg.Store().Counts(ctx)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		c.Infof("Queue is empty.")
		return nil
	}
	for _, r := range rows {
		c.Infof("%s", fmt.Sprintf("%-24s %-10s %d", r.Type, r.Status, r.Count))
	}
	return nil
}

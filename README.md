# laravel-go-pgqueue

[![Go Reference](https://pkg.go.dev/badge/github.com/kitze/laravel-go-pgqueue.svg)](https://pkg.go.dev/github.com/kitze/laravel-go-pgqueue)
[![Go](https://img.shields.io/badge/Go-1.27+-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Zero-Redis PostgreSQL `FOR UPDATE SKIP LOCKED` durable job queue with idempotency keys, exponential backoff, retry caps, dead-letter handling, and a graceful goroutine worker pool for [Laravel for Go (`go.laravel.com`)](https://go.laravel.com).

## Installation

```bash
go get github.com/kitze/laravel-go-pgqueue
```

## Key Features

- **Zero Redis required**: durable queue backed directly by PostgreSQL (`pgx/v5`) using `SELECT ... FOR UPDATE SKIP LOCKED`.
- **Idempotency keys & safe re-arming**: `ON CONFLICT ("key")` leaves active `queued`/`running` jobs untouched while cleanly re-arming `done`/`failed` jobs; supports transactional outbox insertion via `EnqueueTx`.
- **Stale-lock recovery & CAS ownership**: crashed worker leases are reclaimed after `StaleLockDuration`, and `Complete`/`Fail`/`Defer`/`Reschedule` guard on `lockedAt` so stale workers cannot clobber reclaimed leases.
- **Exponential backoff, retries, defer, reschedule & dead-letter**: configurable `ExponentialBackoff` / `ExponentialBackoffWithJitter`, non-retryable `DeadLetter(err)`, attempt-preserving `Defer(until, reason)`, payload-updating `Reschedule(until, payload, reason)`, plus `ListDeadLetter`, `ReplayDeadLetter`, and `PurgeCompleted`.
- **Graceful goroutine worker pool**: bounded concurrency, panic recovery, `RunOnce`, `Drain`, and signal-safe shutdown draining in-flight jobs.
- **Laravel for Go integration**: `pgqueue.New(...)` registers `*pgqueue.Package`, `pgqueue.Store`, `*pgqueue.Worker`, optional `pgqueue:poll` `laravel.Tick`, and `pgqueue:work` / `pgqueue:status` CLI commands.

## Quick Start

### Standalone Usage

```go
store, err := pgqueue.NewPostgresStore(pool)
if err != nil {
	panic(err)
}
_ = store.Migrate(ctx)

_, _ = store.Enqueue(ctx, pgqueue.EnqueueOptions{
	Type:        "capture",
	Subject:     "launch_123",
	Payload:     map[string]any{"url": "https://example.com"},
	MaxAttempts: 3,
})

worker := pgqueue.NewWorker(store, pgqueue.WorkerConfig{
	Concurrency:  4,
	PollInterval: 2 * time.Second,
	Backoff:      pgqueue.ExponentialBackoffWithJitter(5*time.Second, 30*time.Minute, 0.2),
})

worker.Handle("capture", func(ctx context.Context, job pgqueue.Job) error {
	var pl struct {
		URL string `json:"url"`
	}
	if err := job.DecodePayload(&pl); err != nil {
		return pgqueue.DeadLetter(err)
	}
	return captureSite(ctx, pl.URL)
})

_ = worker.Start(ctx) // blocks until ctx is canceled, then drains in-flight jobs
```

### Laravel for Go Integration

```go
package bootstrap

import (
	"context"

	pgqueue "github.com/kitze/laravel-go-pgqueue"
	laravel "go.laravel.com"
)

func Options() laravel.Options {
	return laravel.Options{
		Packages: []laravel.Package{
			pgqueue.New(func(c *pgqueue.Config) {
				c.Pool = dbPool
				c.RegisterTick = true
				c.RegisterHandlers = func(w *pgqueue.Worker) {
					w.Handle("send-digest", func(ctx context.Context, job pgqueue.Job) error {
						return nil
					})
				}
			}),
		},
	}
}
```

## API Overview

| Symbol | Purpose |
| --- | --- |
| `NewPostgresStore(pool, opts...)` | PostgreSQL `SKIP LOCKED` store (`Migrate`, `Enqueue`, `EnqueueTx`, `Claim`, `Complete`, `Fail`, `Defer`, `Reschedule`, `ListDeadLetter`, `ReplayDeadLetter`, `PurgeCompleted`, `Counts`) |
| `NewMemoryStore(opts...)` | Concurrency-safe in-memory `Store` with identical semantics for unit tests |
| `NewWorker(store, cfg)` | Bounded goroutine worker pool (`Handle`, `HandleDefault`, `OnDeadLetter`, `RunOnce`, `Drain`, `Start`) |
| `ExponentialBackoff` / `ExponentialBackoffWithJitter` | Capped exponential retry backoff helpers |
| `DeadLetter` / `Defer` / `Reschedule` | Handler return errors controlling dead-lettering, attempt-free deferral, and rescheduling |
| `New(configure...)` / `From(ctx)` / `StoreFrom(ctx)` / `WorkerFrom(ctx)` | Laravel for Go `laravel.Package` provider + `pgqueue:work` / `pgqueue:status` commands |

## Verification

```bash
go vet ./...
go test -count=1 -race ./...
```

## License

MIT — see [LICENSE](LICENSE).

package pgqueue

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/routing"
	"go.laravel.com/web"
)

func TestMemoryStoreIdempotencyAndRearming(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	store := NewMemoryStore(WithMemoryClock(func() time.Time { return now }))
	ctx := context.Background()

	// 1. Initial enqueue
	j1, err := store.Enqueue(ctx, EnqueueOptions{
		Type:        "email",
		Subject:     "user-42",
		Payload:     map[string]any{"template": "welcome"},
		MaxAttempts: 3,
	})
	if err != nil {
		t.Fatalf("Enqueue failed: %v", err)
	}
	if j1.Key != "email:user-42" || j1.Status != StatusQueued || j1.MaxAttempts != 3 {
		t.Fatalf("unexpected job: %+v", j1)
	}

	// 2. Duplicate enqueue while queued MUST NOT clobber payload or duplicate row.
	jDup, err := store.Enqueue(ctx, EnqueueOptions{
		Type:    "email",
		Subject: "user-42",
		Payload: map[string]any{"template": "should-not-overwrite"},
	})
	if err != nil {
		t.Fatalf("duplicate Enqueue failed: %v", err)
	}
	if jDup.ID != j1.ID || !strings.Contains(string(jDup.Payload), "welcome") {
		t.Fatalf("expected active queued job untouched, got %+v", jDup)
	}

	// 3. Claim and complete.
	claimed, err := store.Claim(ctx, ClaimOptions{Limit: 5, Now: now})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("Claim = (%d, %v), want 1", len(claimed), err)
	}
	if err := store.Complete(ctx, claimed[0], now.Add(time.Second)); err != nil {
		t.Fatalf("Complete failed: %v", err)
	}

	// 4. Re-arm completed job with the same idempotency key resets attempts & payload.
	jRearmed, err := store.Enqueue(ctx, EnqueueOptions{
		Type:    "email",
		Subject: "user-42",
		Payload: map[string]any{"template": "welcome-v2"},
	})
	if err != nil {
		t.Fatalf("re-arm Enqueue failed: %v", err)
	}
	if jRearmed.ID != j1.ID || jRearmed.Status != StatusQueued || jRearmed.Attempts != 0 || !strings.Contains(string(jRearmed.Payload), "welcome-v2") {
		t.Fatalf("expected re-armed job, got %+v", jRearmed)
	}
}

func TestStaleLockReclaimAndCASOwnership(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	store := NewMemoryStore(WithMemoryClock(func() time.Time { return now }))
	ctx := context.Background()

	_, _ = store.Enqueue(ctx, EnqueueOptions{Type: "capture", Subject: "site-1", MaxAttempts: 3})

	// Worker A claims job at t=0.
	c1, err := store.Claim(ctx, ClaimOptions{Limit: 1, Now: now, StaleLockDuration: 5 * time.Minute})
	if err != nil || len(c1) != 1 {
		t.Fatalf("Worker A claim failed: %d %v", len(c1), err)
	}

	// At t=4m, lock is NOT stale -> Worker B claims nothing.
	cNone, _ := store.Claim(ctx, ClaimOptions{Limit: 1, Now: now.Add(4 * time.Minute), StaleLockDuration: 5 * time.Minute})
	if len(cNone) != 0 {
		t.Fatalf("expected 0 claims before stale cutoff, got %d", len(cNone))
	}

	// At t=6m, lock IS stale -> Worker B reclaims job (attempts=2, new lockedAt).
	tReclaim := now.Add(6 * time.Minute)
	c2, _ := store.Claim(ctx, ClaimOptions{Limit: 1, Now: tReclaim, StaleLockDuration: 5 * time.Minute})
	if len(c2) != 1 || c2[0].Attempts != 2 {
		t.Fatalf("expected stale reclaim with attempts=2, got %+v", c2)
	}

	// Stale Worker A tries to Complete with old lockedAt -> CAS guard MUST ignore it!
	_ = store.Complete(ctx, c1[0], tReclaim.Add(time.Second))
	snap, _ := store.Get(c2[0].ID)
	if snap.Status != StatusRunning {
		t.Fatalf("stale worker overwrote newer lease: status=%q want=%q", snap.Status, StatusRunning)
	}

	// Active Worker B completes cleanly.
	_ = store.Complete(ctx, c2[0], tReclaim.Add(2*time.Second))
	snap, _ = store.Get(c2[0].ID)
	if snap.Status != StatusDone {
		t.Fatalf("expected done after active owner complete, got %q", snap.Status)
	}
}

func TestExponentialBackoffAndRetriesToDeadLetterAndReplay(t *testing.T) {
	b := ExponentialBackoff(5*time.Second, 25*time.Second)
	if got := b(1); got != 5*time.Second {
		t.Fatalf("attempt 1 = %s, want 5s", got)
	}
	if got := b(2); got != 10*time.Second {
		t.Fatalf("attempt 2 = %s, want 10s", got)
	}
	if got := b(3); got != 20*time.Second {
		t.Fatalf("attempt 3 = %s, want 20s", got)
	}
	if got := b(4); got != 25*time.Second {
		t.Fatalf("attempt 4 = %s, want clamped 25s", got)
	}

	bj := ExponentialBackoffWithJitter(10*time.Second, 30*time.Second, 0.2)
	for i := 0; i < 20; i++ {
		d := bj(1)
		if d < 8*time.Second || d > 12*time.Second {
			t.Fatalf("jittered delay out of [8s,12s]: %s", d)
		}
	}

	// End-to-end retry -> dead-letter -> replay -> succeed!
	var mu sync.Mutex
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	store := NewMemoryStore(WithMemoryClock(clock))
	w := NewWorker(store, WorkerConfig{
		Concurrency: 2,
		Backoff:     ExponentialBackoff(10*time.Second, time.Minute),
		Clock:       clock,
	})

	var attempts atomic.Int32
	var deadLetterCalled atomic.Int32
	shouldFail := atomic.Bool{}
	shouldFail.Store(true)

	w.Handle("webhook", func(_ context.Context, _ Job) error {
		attempts.Add(1)
		if shouldFail.Load() {
			return errors.New("upstream 503")
		}
		return nil
	})
	w.OnDeadLetter(func(_ context.Context, j Job, cause error) {
		deadLetterCalled.Add(1)
		if j.Key != "webhook:evt_1" || !strings.Contains(cause.Error(), "503") {
			t.Errorf("unexpected dead-letter hook args: job=%+v err=%v", j, cause)
		}
	})

	ctx := context.Background()
	enq, _ := store.Enqueue(ctx, EnqueueOptions{Type: "webhook", Subject: "evt_1", MaxAttempts: 3})

	// Attempt 1 fails -> backoff 10s
	if n, err := w.RunOnce(ctx); err != nil || n != 1 {
		t.Fatalf("attempt 1 RunOnce = (%d, %v)", n, err)
	}
	// Not due yet at +5s
	advance(5 * time.Second)
	if n, _ := w.RunOnce(ctx); n != 0 {
		t.Fatalf("expected 0 due jobs before backoff expires, got %d", n)
	}

	// Attempt 2 at +10s -> fails -> backoff 20s
	advance(6 * time.Second)
	if n, err := w.RunOnce(ctx); err != nil || n != 1 {
		t.Fatalf("attempt 2 RunOnce = (%d, %v)", n, err)
	}

	// Attempt 3 at +21s -> exhausted -> dead-lettered!
	advance(21 * time.Second)
	if n, err := w.RunOnce(ctx); err != nil || n != 1 {
		t.Fatalf("attempt 3 RunOnce = (%d, %v)", n, err)
	}
	if attempts.Load() != 3 || deadLetterCalled.Load() != 1 {
		t.Fatalf("expected 3 attempts & 1 dead-letter callback, got attempts=%d dl=%d", attempts.Load(), deadLetterCalled.Load())
	}

	dlJobs, err := store.ListDeadLetter(ctx, 10)
	if err != nil || len(dlJobs) != 1 || dlJobs[0].ID != enq.ID {
		t.Fatalf("expected 1 dead-letter job, got %+v err=%v", dlJobs, err)
	}

	// Replay dead-letter job and let it succeed.
	shouldFail.Store(false)
	if err := store.ReplayDeadLetter(ctx, enq.ID, clock(), clock()); err != nil {
		t.Fatalf("ReplayDeadLetter failed: %v", err)
	}
	if n, err := w.RunOnce(ctx); err != nil || n != 1 {
		t.Fatalf("replay RunOnce = (%d, %v)", n, err)
	}
	snap, _ := store.Get(enq.ID)
	if snap.Status != StatusDone {
		t.Fatalf("expected done after replay, got %q", snap.Status)
	}

	// PurgeCompleted cleans old done jobs.
	purged, err := store.PurgeCompleted(ctx, clock().Add(time.Minute))
	if err != nil || purged != 1 {
		t.Fatalf("PurgeCompleted = (%d, %v), want 1", purged, err)
	}
}

func TestDeferRescheduleDeadLetterAndPanicRecovery(t *testing.T) {
	now := time.Date(2026, 12, 7, 13, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	store := NewMemoryStore(WithMemoryClock(clock))
	w := NewWorker(store, WorkerConfig{Concurrency: 4, Clock: clock})

	w.Handle("defer-job", func(_ context.Context, _ Job) error {
		return Defer(now.Add(time.Minute), "rate limited")
	})
	w.Handle("resched-job", func(_ context.Context, _ Job) error {
		return Reschedule(now.Add(2*time.Minute), map[string]any{"round": 2}, "quorum retry")
	})
	w.Handle("fatal-job", func(_ context.Context, _ Job) error {
		return DeadLetter(errors.New("invalid payload"))
	})
	w.Handle("panic-job", func(_ context.Context, _ Job) error {
		panic("boom")
	})

	ctx := context.Background()
	jDefer, _ := store.Enqueue(ctx, EnqueueOptions{Type: "defer-job", Subject: "1", MaxAttempts: 3})
	jResched, _ := store.Enqueue(ctx, EnqueueOptions{Type: "resched-job", Subject: "1", MaxAttempts: 3, Payload: map[string]any{"round": 1}})
	jFatal, _ := store.Enqueue(ctx, EnqueueOptions{Type: "fatal-job", Subject: "1", MaxAttempts: 5})
	jPanic, _ := store.Enqueue(ctx, EnqueueOptions{Type: "panic-job", Subject: "1", MaxAttempts: 3})

	n, err := w.RunOnce(ctx)
	if err != nil || n != 4 {
		t.Fatalf("RunOnce = (%d, %v), want 4", n, err)
	}

	sDefer, _ := store.Get(jDefer.ID)
	if sDefer.Status != StatusQueued || sDefer.Attempts != 0 || !sDefer.RunAt.Equal(now.Add(time.Minute)) {
		t.Fatalf("Defer did not preserve attempts=0 and future runAt: %+v", sDefer)
	}

	sResched, _ := store.Get(jResched.ID)
	var pl map[string]int
	_ = sResched.DecodePayload(&pl)
	if sResched.Status != StatusQueued || sResched.Attempts != 0 || pl["round"] != 2 {
		t.Fatalf("Reschedule mismatch: %+v pl=%v", sResched, pl)
	}

	sFatal, _ := store.Get(jFatal.ID)
	if sFatal.Status != StatusFailed || sFatal.Attempts != 1 {
		t.Fatalf("DeadLetter should fail immediately on attempt 1: %+v", sFatal)
	}

	sPanic, _ := store.Get(jPanic.ID)
	if sPanic.Status != StatusQueued || sPanic.LastError == nil || !strings.Contains(*sPanic.LastError, "panic: boom") {
		t.Fatalf("panic recovery should catch panic and schedule retry: %+v", sPanic)
	}
}

func TestWorkerPoolConcurrencyAndGracefulShutdown(t *testing.T) {
	store := NewMemoryStore()
	ctx, cancel := context.WithCancel(context.Background())

	var started atomic.Int32
	var completed atomic.Int32
	inFlightGate := make(chan struct{})

	w := NewWorker(store, WorkerConfig{
		Concurrency:     4,
		PollInterval:    10 * time.Millisecond,
		ShutdownTimeout: 5 * time.Second,
	})
	w.Handle("work", func(_ context.Context, _ Job) error {
		if started.Add(1) == 4 {
			close(inFlightGate)
		}
		time.Sleep(40 * time.Millisecond)
		completed.Add(1)
		return nil
	})

	for i := 0; i < 8; i++ {
		_, _ = store.Enqueue(context.Background(), EnqueueOptions{Type: "work"})
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- w.Start(ctx)
	}()

	// Wait until 4 jobs are simultaneously in flight, then cancel worker context.
	select {
	case <-inFlightGate:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for concurrent workers to start")
	}
	cancel()

	if err := <-errCh; err != nil {
		t.Fatalf("graceful shutdown returned error: %v", err)
	}
	// Every started job must have completed and persisted cleanly.
	if completed.Load() != started.Load() || completed.Load() < 4 {
		t.Fatalf("in-flight jobs lost during shutdown: started=%d completed=%d", started.Load(), completed.Load())
	}

	counts, err := store.Counts(context.Background())
	if err != nil {
		t.Fatalf("Counts failed: %v", err)
	}
	doneCount := 0
	for _, r := range counts {
		if r.Status == StatusDone {
			doneCount += r.Count
		}
	}
	if int32(doneCount) != completed.Load() {
		t.Fatalf("persisted done count = %d, completed = %d", doneCount, completed.Load())
	}
}

func TestSchemaSQLAndTableValidation(t *testing.T) {
	ddl, err := SchemaSQL("background_jobs")
	if err != nil {
		t.Fatalf("SchemaSQL valid name failed: %v", err)
	}
	if !strings.Contains(ddl, `CREATE TABLE IF NOT EXISTS "background_jobs"`) ||
		!strings.Contains(ddl, `"background_jobs_key_key"`) {
		t.Fatalf("unexpected DDL:\n%s", ddl)
	}

	for _, bad := range []string{"jobs; DROP TABLE users;", "123bad", "bad-name", "public.jobs"} {
		if _, err := ValidateTableName(bad); !errors.Is(err, ErrInvalidTableName) {
			t.Fatalf("expected ErrInvalidTableName for %q, got %v", bad, err)
		}
	}
}

func TestLaravelPackageRegistration(t *testing.T) {
	env := config.NewEnv(map[string]string{
		"APP_ENV":               "testing",
		"APP_KEY":               "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
		"SESSION_DRIVER":        "memory",
		"CACHE_STORE":           "memory",
		"PGQUEUE_CONCURRENCY":   "6",
		"PGQUEUE_POLL_INTERVAL": "500ms",
		"PGQUEUE_REGISTER_TICK": "true",
	})

	var ran atomic.Int32
	pkg := New(func(c *Config) {
		c.AllowMemoryStore = true
		c.RegisterHandlers = func(w *Worker) {
			w.Handle("ping", func(_ context.Context, _ Job) error {
				ran.Add(1)
				return nil
			})
		}
	})

	var resolvedPkg *Package
	var resolvedStore Store
	var resolvedWorker *Worker

	app, err := laravel.New(laravel.Options{
		Env:      env,
		Config:   config.FromEnv(env),
		Packages: []laravel.Package{pkg},
		Routes: laravel.Routes{
			Bare: func(route *routing.Router, _ *config.Config) {
				route.Get("/probe", func(r *web.Request) *web.Response {
					resolvedPkg = From(r.Context())
					resolvedStore = StoreFrom(r.Context())
					resolvedWorker = WorkerFrom(r.Context())
					return web.Text("ok")
				})
			},
		},
	})
	if err != nil {
		t.Fatalf("laravel.New failed: %v", err)
	}
	defer func() { _ = app.Close() }()

	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/probe", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("probe status = %d", rec.Code)
	}
	if resolvedPkg != pkg || resolvedStore == nil || resolvedWorker == nil {
		t.Fatalf("service resolution failed: pkg=%v store=%v worker=%v", resolvedPkg, resolvedStore, resolvedWorker)
	}
	if resolvedWorker.Config().Concurrency != 6 || resolvedWorker.Config().PollInterval != 500*time.Millisecond {
		t.Fatalf("env config not applied: %+v", resolvedWorker.Config())
	}

	_, err = resolvedStore.Enqueue(context.Background(), EnqueueOptions{Type: "ping", Subject: "1"})
	if err != nil {
		t.Fatalf("Enqueue failed: %v", err)
	}
	n, err := resolvedWorker.Drain(context.Background(), 5)
	if err != nil || n != 1 || ran.Load() != 1 {
		t.Fatalf("Drain = (%d, %v), ran=%d", n, err, ran.Load())
	}
}

func TestPostgresStoreLiveIntegration(t *testing.T) {
	dbURL := os.Getenv("PGQUEUE_TEST_DATABASE_URL")
	if dbURL == "" {
		t.Skip("set PGQUEUE_TEST_DATABASE_URL to run live PostgreSQL SKIP LOCKED tests")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pool.Close()

	table := "pgqueue_test_jobs_" + strings.TrimPrefix(newJobID(), "job_")[:8]
	store, err := NewPostgresStore(pool, WithTableName(table))
	if err != nil {
		t.Fatalf("NewPostgresStore: %v", err)
	}
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	defer func() { _, _ = pool.Exec(ctx, `DROP TABLE IF EXISTS "`+table+`"`) }()

	j, err := store.Enqueue(ctx, EnqueueOptions{
		Type:        "live",
		Subject:     "abc",
		Payload:     map[string]any{"x": 1},
		MaxAttempts: 2,
	})
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	claimed, err := store.Claim(ctx, ClaimOptions{Types: []string{"live"}, Limit: 2})
	if err != nil || len(claimed) != 1 || claimed[0].ID != j.ID {
		t.Fatalf("Claim = (%+v, %v)", claimed, err)
	}
	if err := store.Complete(ctx, claimed[0], time.Now().UTC()); err != nil {
		t.Fatalf("Complete: %v", err)
	}
}

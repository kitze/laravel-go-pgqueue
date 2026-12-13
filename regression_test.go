package pgqueue

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/console"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
}

func TestUnconfiguredWorkerDoesNotClaimOrDeadLetter(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	j1, err := store.Enqueue(ctx, EnqueueOptions{Type: "emails", Subject: "1"})
	if err != nil {
		t.Fatalf("Enqueue j1: %v", err)
	}
	j2, err := store.Enqueue(ctx, EnqueueOptions{Type: "reports", Subject: "2"})
	if err != nil {
		t.Fatalf("Enqueue j2: %v", err)
	}

	w := NewWorker(store, WorkerConfig{Logger: quietLogger()})
	if n, err := w.RunOnce(ctx); !errors.Is(err, ErrNoHandlers) || n != 0 {
		t.Fatalf("unconfigured RunOnce = (%d, %v), want (0, ErrNoHandlers)", n, err)
	}
	if err := w.Start(ctx); !errors.Is(err, ErrNoHandlers) {
		t.Fatalf("unconfigured Start = %v, want ErrNoHandlers", err)
	}

	// Registering a nil handler must not make the worker claim jobs.
	w.Handle("emails", nil)
	if n, err := w.RunOnce(ctx); !errors.Is(err, ErrNoHandlers) || n != 0 {
		t.Fatalf("nil-handler RunOnce = (%d, %v), want (0, ErrNoHandlers)", n, err)
	}

	// Explicit Types referencing an unregistered type without default handler must fail.
	wTyped := NewWorker(store, WorkerConfig{
		Types:  []string{"emails", "reports"},
		Logger: quietLogger(),
	})
	wTyped.Handle("emails", func(_ context.Context, _ Job) error { return nil })
	if n, err := wTyped.RunOnce(ctx); !errors.Is(err, ErrNoHandler) || n != 0 {
		t.Fatalf("mismatched Types RunOnce = (%d, %v), want (0, ErrNoHandler)", n, err)
	}

	for _, id := range []string{j1.ID, j2.ID} {
		snap, ok := store.Get(id)
		if !ok || snap.Status != StatusQueued || snap.Attempts != 0 {
			t.Fatalf("job %s mutated by unconfigured worker: %+v", id, snap)
		}
	}
}

func TestStaleLockReclamationEnforcesMaxAttempts(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 13, 8, 0, 0, 0, time.UTC)
	store := NewMemoryStore(WithMemoryClock(func() time.Time { return now }))

	enq, err := store.Enqueue(ctx, EnqueueOptions{
		Type:        "sync",
		Subject:     "acct-1",
		MaxAttempts: 3,
	})
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	stale := 5 * time.Minute
	for wantAttempt := 1; wantAttempt <= 3; wantAttempt++ {
		claimed, err := store.Claim(ctx, ClaimOptions{Limit: 1, Now: now, StaleLockDuration: stale})
		if err != nil || len(claimed) != 1 || claimed[0].Attempts != wantAttempt {
			t.Fatalf("attempt %d Claim = (%+v, %v)", wantAttempt, claimed, err)
		}
		// Abandon the lease and advance past stale threshold.
		now = now.Add(stale + time.Minute)
	}

	// On the next claim, the stale job has exhausted MaxAttempts (3) and must be
	// transitioned to failed instead of delivered a fourth time.
	claimed, err := store.Claim(ctx, ClaimOptions{Limit: 5, Now: now, StaleLockDuration: stale})
	if err != nil {
		t.Fatalf("final Claim error: %v", err)
	}
	if len(claimed) != 0 {
		t.Fatalf("expected 0 claimed jobs after max attempts, got %+v", claimed)
	}

	snap, ok := store.Get(enq.ID)
	if !ok {
		t.Fatal("job missing")
	}
	if snap.Status != StatusFailed || snap.Attempts != 3 || snap.LockedAt != nil {
		t.Fatalf("expected failed job with attempts=3 and nil lock, got %+v", snap)
	}
	if snap.LastError == nil || !strings.Contains(*snap.LastError, "stale lock") {
		t.Fatalf("expected stale lock expiration error, got %+v", snap.LastError)
	}
}

func TestRunOnceDoesNotPrematurelyLeaseBeyondConcurrency(t *testing.T) {
	ctx := context.Background()
	var clockMu sync.Mutex
	now := time.Date(2026, 12, 13, 9, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	store := NewMemoryStore(WithMemoryClock(clock))
	for i := 0; i < 3; i++ {
		if _, err := store.Enqueue(ctx, EnqueueOptions{Type: "slow", Subject: fmt.Sprintf("%d", i)}); err != nil {
			t.Fatalf("Enqueue %d: %v", i, err)
		}
	}

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var runs sync.Map
	var doubleDispatched atomic.Bool

	recordRun := func(id string) {
		if _, loaded := runs.LoadOrStore(id, true); loaded {
			doubleDispatched.Store(true)
		}
	}

	w1 := NewWorker(store, WorkerConfig{
		Concurrency:        1,
		BatchSize:          3,
		StaleLockDuration:  5 * time.Minute,
		LeaseRenewInterval: -1,
		Clock:              clock,
		Logger:             quietLogger(),
	})
	var firstOnce sync.Once
	w1.Handle("slow", func(_ context.Context, j Job) error {
		recordRun(j.ID)
		firstOnce.Do(func() {
			close(firstStarted)
			<-releaseFirst
		})
		return nil
	})

	w2 := NewWorker(store, WorkerConfig{
		Concurrency:        2,
		BatchSize:          3,
		StaleLockDuration:  5 * time.Minute,
		LeaseRenewInterval: -1,
		Clock:              clock,
		Logger:             quietLogger(),
	})
	w2.Handle("slow", func(_ context.Context, j Job) error {
		recordRun(j.ID)
		return nil
	})

	w1Done := make(chan error, 1)
	go func() {
		_, err := w1.RunOnce(ctx)
		w1Done <- err
	}()

	<-firstStarted
	// Advance clock below stale threshold so job 1 stays owned by w1, while jobs
	// 2 and 3 MUST still be queued (not prematurely leased by w1).
	advance(2 * time.Minute)

	n2, err := w2.RunOnce(ctx)
	if err != nil {
		t.Fatalf("w2.RunOnce: %v", err)
	}
	if n2 != 2 {
		t.Fatalf("expected w2 to claim the 2 unleased waiting jobs, got %d", n2)
	}

	close(releaseFirst)
	if err := <-w1Done; err != nil {
		t.Fatalf("w1.RunOnce: %v", err)
	}
	if doubleDispatched.Load() {
		t.Fatal("a job was dispatched by both workers")
	}
}

type faultStore struct {
	Store
	completeErr   error
	failErr       error
	deferErr      error
	rescheduleErr error
}

func (f *faultStore) Complete(ctx context.Context, job Job, now time.Time) error {
	if f.completeErr != nil {
		return f.completeErr
	}
	return f.Store.Complete(ctx, job, now)
}

func (f *faultStore) Fail(ctx context.Context, job Job, errMsg string, now time.Time, nextRunAt time.Time, forceDeadLetter bool) (bool, error) {
	if f.failErr != nil {
		return false, f.failErr
	}
	return f.Store.Fail(ctx, job, errMsg, now, nextRunAt, forceDeadLetter)
}

func (f *faultStore) Defer(ctx context.Context, job Job, until time.Time, now time.Time) error {
	if f.deferErr != nil {
		return f.deferErr
	}
	return f.Store.Defer(ctx, job, until, now)
}

func (f *faultStore) Reschedule(ctx context.Context, job Job, until time.Time, payload any, now time.Time) error {
	if f.rescheduleErr != nil {
		return f.rescheduleErr
	}
	return f.Store.Reschedule(ctx, job, until, payload, now)
}

func TestPersistenceFailuresPropagated(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("storage write failed")

	cases := []struct {
		name    string
		fault   func(*faultStore)
		handler HandlerFunc
	}{
		{
			name:    "complete",
			fault:   func(f *faultStore) { f.completeErr = boom },
			handler: func(_ context.Context, _ Job) error { return nil },
		},
		{
			name:    "defer",
			fault:   func(f *faultStore) { f.deferErr = boom },
			handler: func(_ context.Context, _ Job) error { return Defer(time.Now().Add(time.Minute), "later") },
		},
		{
			name:  "reschedule",
			fault: func(f *faultStore) { f.rescheduleErr = boom },
			handler: func(_ context.Context, _ Job) error {
				return Reschedule(time.Now().Add(time.Minute), map[string]int{"x": 1}, "next")
			},
		},
		{
			name:    "fail",
			fault:   func(f *faultStore) { f.failErr = boom },
			handler: func(_ context.Context, _ Job) error { return errors.New("handler boom") },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mem := NewMemoryStore()
			fs := &faultStore{Store: mem}
			tc.fault(fs)

			if _, err := fs.Enqueue(ctx, EnqueueOptions{Type: "t"}); err != nil {
				t.Fatalf("Enqueue: %v", err)
			}
			w := NewWorker(fs, WorkerConfig{Concurrency: 1, Logger: quietLogger()})
			w.Handle("t", tc.handler)

			n, err := w.RunOnce(ctx)
			if !errors.Is(err, boom) || n != 1 {
				t.Fatalf("RunOnce = (%d, %v), want (1, %v)", n, err, boom)
			}

			// Verify Drain accounts for work and propagates error.
			if _, err := fs.Enqueue(ctx, EnqueueOptions{Type: "t"}); err != nil {
				t.Fatalf("Enqueue 2: %v", err)
			}
			nDrain, errDrain := w.Drain(ctx, 5)
			if !errors.Is(errDrain, boom) || nDrain != 1 {
				t.Fatalf("Drain = (%d, %v), want (1, %v)", nDrain, errDrain, boom)
			}

			// Verify CLI propagates persistence error on --once.
			if _, err := fs.Enqueue(ctx, EnqueueOptions{Type: "t"}); err != nil {
				t.Fatalf("Enqueue 3: %v", err)
			}
			pkg := &Package{store: fs, worker: w}
			cmd := &workCommand{pkg: pkg, once: true}
			var out bytes.Buffer
			if err := cmd.Run(ctx, console.New(strings.NewReader(""), &out, &out)); !errors.Is(err, boom) {
				t.Fatalf("CLI --once = %v, want %v", err, boom)
			}
		})
	}
}

func TestIdempotencyKeyTypeMismatchAndCompositeKeyEscaping(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	store := NewMemoryStore(WithMemoryClock(func() time.Time { return now }))

	// Composite keys with colons must not collide.
	k1, err := store.Enqueue(ctx, EnqueueOptions{Type: "a:b", Subject: "c"})
	if err != nil {
		t.Fatalf("Enqueue a:b/c: %v", err)
	}
	k2, err := store.Enqueue(ctx, EnqueueOptions{Type: "a", Subject: "b:c"})
	if err != nil {
		t.Fatalf("Enqueue a/b:c: %v", err)
	}
	if k1.Key == k2.Key || k1.ID == k2.ID {
		t.Fatalf("ambiguous composite keys collided: k1=%+v k2=%+v", k1, k2)
	}

	// Explicit key conflict across all four job states must return ErrJobTypeMismatch.
	orig, err := store.Enqueue(ctx, EnqueueOptions{
		Key:         "shared-key",
		Type:        "generate-report",
		Payload:     map[string]string{"v": "orig"},
		MaxAttempts: 1,
	})
	if err != nil {
		t.Fatalf("Enqueue orig: %v", err)
	}

	// 1. queued
	if _, err := store.Enqueue(ctx, EnqueueOptions{Key: "shared-key", Type: "send-email"}); !errors.Is(err, ErrJobTypeMismatch) {
		t.Fatalf("queued mismatch = %v, want ErrJobTypeMismatch", err)
	}

	// 2. running
	claimed, err := store.Claim(ctx, ClaimOptions{Types: []string{"generate-report"}, Limit: 1, Now: now})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("Claim: %+v %v", claimed, err)
	}
	if _, err := store.Enqueue(ctx, EnqueueOptions{Key: "shared-key", Type: "send-email"}); !errors.Is(err, ErrJobTypeMismatch) {
		t.Fatalf("running mismatch = %v, want ErrJobTypeMismatch", err)
	}

	// 3. done
	if err := store.Complete(ctx, claimed[0], now.Add(time.Second)); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if _, err := store.Enqueue(ctx, EnqueueOptions{Key: "shared-key", Type: "send-email", Payload: map[string]string{"v": "hijack"}}); !errors.Is(err, ErrJobTypeMismatch) {
		t.Fatalf("done mismatch = %v, want ErrJobTypeMismatch", err)
	}
	snap, _ := store.Get(orig.ID)
	if snap.Status != StatusDone || snap.Type != "generate-report" || !strings.Contains(string(snap.Payload), "orig") {
		t.Fatalf("done job mutated on type mismatch: %+v", snap)
	}

	// 4. failed
	if _, err := store.Enqueue(ctx, EnqueueOptions{Key: "shared-key", Type: "generate-report", MaxAttempts: 1}); err != nil {
		t.Fatalf("re-arm same type: %v", err)
	}
	claimed, _ = store.Claim(ctx, ClaimOptions{Types: []string{"generate-report"}, Limit: 1, Now: now.Add(2 * time.Second)})
	if _, err := store.Fail(ctx, claimed[0], "boom", now.Add(3*time.Second), now, true); err != nil {
		t.Fatalf("Fail: %v", err)
	}
	if _, err := store.Enqueue(ctx, EnqueueOptions{Key: "shared-key", Type: "send-email"}); !errors.Is(err, ErrJobTypeMismatch) {
		t.Fatalf("failed mismatch = %v, want ErrJobTypeMismatch", err)
	}
}

type mockRow struct {
	job Job
	err error
}

func (r mockRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	*(dest[0].(*string)) = r.job.ID
	*(dest[1].(*string)) = r.job.Key
	*(dest[2].(*string)) = r.job.Type
	*(dest[3].(*string)) = r.job.Status
	*(dest[4].(*json.RawMessage)) = r.job.Payload
	*(dest[5].(*int)) = r.job.Attempts
	*(dest[6].(*int)) = r.job.MaxAttempts
	*(dest[7].(*time.Time)) = r.job.RunAt
	*(dest[8].(**time.Time)) = r.job.LockedAt
	*(dest[9].(*int64)) = r.job.LeaseVersion
	*(dest[10].(**string)) = r.job.LastError
	*(dest[11].(*time.Time)) = r.job.CreatedAt
	*(dest[12].(*time.Time)) = r.job.UpdatedAt
	return nil
}

type scriptedExecer struct {
	queries []string
	rows    []mockRow
	idx     int
}

func (s *scriptedExecer) Exec(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

func (s *scriptedExecer) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	s.queries = append(s.queries, sql)
	if s.idx >= len(s.rows) {
		return mockRow{err: errors.New("unexpected query")}
	}
	r := s.rows[s.idx]
	s.idx++
	return r
}

func TestPostgresEnqueueTxConflictHandling(t *testing.T) {
	ctx := context.Background()
	store, err := NewPostgresStore(nil)
	if err != nil {
		t.Fatalf("NewPostgresStore: %v", err)
	}

	t.Run("type mismatch returns ErrJobTypeMismatch", func(t *testing.T) {
		ex := &scriptedExecer{
			rows: []mockRow{
				{err: pgx.ErrNoRows},
				{job: Job{ID: "job_1", Key: "k1", Type: "other-type", Status: StatusDone}},
			},
		}
		_, err := store.EnqueueTx(ctx, ex, EnqueueOptions{Key: "k1", Type: "want-type"})
		if !errors.Is(err, ErrJobTypeMismatch) {
			t.Fatalf("EnqueueTx = %v, want ErrJobTypeMismatch", err)
		}
		if !strings.Contains(ex.queries[0], `AND "jobs"."type" = EXCLUDED."type"`) {
			t.Fatalf("INSERT missing type guard:\n%s", ex.queries[0])
		}
		if !strings.Contains(ex.queries[1], "FOR UPDATE") {
			t.Fatalf("fallback SELECT missing FOR UPDATE:\n%s", ex.queries[1])
		}
	})

	t.Run("retries after concurrent purge", func(t *testing.T) {
		want := Job{ID: "job_2", Key: "k2", Type: "email", Status: StatusQueued}
		ex := &scriptedExecer{
			rows: []mockRow{
				{err: pgx.ErrNoRows}, // conflict with active row
				{err: pgx.ErrNoRows}, // concurrently purged before SELECT
				{job: want},          // retry INSERT succeeds
			},
		}
		got, err := store.EnqueueTx(ctx, ex, EnqueueOptions{Key: "k2", Type: "email"})
		if err != nil || got.ID != want.ID {
			t.Fatalf("EnqueueTx = (%+v, %v), want %+v", got, err, want)
		}
	})

	t.Run("retries rearm after concurrent completion", func(t *testing.T) {
		want := Job{ID: "job_3", Key: "k3", Type: "email", Status: StatusQueued}
		ex := &scriptedExecer{
			rows: []mockRow{
				{err: pgx.ErrNoRows},
				{job: Job{ID: "job_3", Key: "k3", Type: "email", Status: StatusDone}},
				{job: want},
			},
		}
		got, err := store.EnqueueTx(ctx, ex, EnqueueOptions{Key: "k3", Type: "email"})
		if err != nil || got.Status != StatusQueued {
			t.Fatalf("EnqueueTx = (%+v, %v), want rearmed queued job", got, err)
		}
	})
}

func TestPanickingDeadLetterHookAndBackoffRecovered(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 13, 11, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	store := NewMemoryStore(WithMemoryClock(clock))

	var backoffCalls atomic.Int32
	w := NewWorker(store, WorkerConfig{
		Concurrency: 1,
		Clock:       clock,
		Logger:      quietLogger(),
		Backoff: func(_ int) time.Duration {
			backoffCalls.Add(1)
			panic("backoff exploded")
		},
	})

	var hookCalls atomic.Int32
	w.OnDeadLetter(func(_ context.Context, _ Job, _ error) {
		hookCalls.Add(1)
		panic("hook exploded")
	})

	var okRan atomic.Int32
	w.Handle("retryable", func(_ context.Context, _ Job) error { return errors.New("transient") })
	w.Handle("fatal", func(_ context.Context, _ Job) error { return DeadLetter(errors.New("terminal")) })
	w.Handle("ok", func(_ context.Context, _ Job) error {
		okRan.Add(1)
		return nil
	})

	jFatal, _ := store.Enqueue(ctx, EnqueueOptions{Type: "fatal", Subject: "1", MaxAttempts: 5})
	if n, err := w.RunOnce(ctx); err != nil || n != 1 {
		t.Fatalf("fatal RunOnce = (%d, %v)", n, err)
	}
	if backoffCalls.Load() != 0 {
		t.Fatalf("backoff should not run for dead-lettered job, calls=%d", backoffCalls.Load())
	}
	if hookCalls.Load() != 1 {
		t.Fatalf("expected dead-letter hook called once, got %d", hookCalls.Load())
	}
	snapFatal, _ := store.Get(jFatal.ID)
	if snapFatal.Status != StatusFailed {
		t.Fatalf("expected failed status despite panicking hook, got %+v", snapFatal)
	}

	jRetry, _ := store.Enqueue(ctx, EnqueueOptions{Type: "retryable", Subject: "1", MaxAttempts: 3, RunAt: now.Add(-time.Second)})
	jOK, _ := store.Enqueue(ctx, EnqueueOptions{Type: "ok", Subject: "1", RunAt: now})
	if n, err := w.RunOnce(ctx); err != nil || n != 1 {
		t.Fatalf("retryable RunOnce = (%d, %v)", n, err)
	}
	snapRetry, _ := store.Get(jRetry.ID)
	if snapRetry.Status != StatusQueued || !snapRetry.RunAt.Equal(now.Add(DefaultBackoffBase)) {
		t.Fatalf("expected fallback backoff after panicking backoff, got %+v", snapRetry)
	}

	if n, err := w.RunOnce(ctx); err != nil || n != 1 || okRan.Load() != 1 {
		t.Fatalf("subsequent ok job failed to process: n=%d err=%v okRan=%d", n, err, okRan.Load())
	}
	snapOK, _ := store.Get(jOK.ID)
	if snapOK.Status != StatusDone {
		t.Fatalf("expected ok job done, got %+v", snapOK)
	}
}

func TestTruncateErrorUTF8AndNULSanitization(t *testing.T) {
	boundary := strings.Repeat("a", MaxErrorLength-1) + "🔥"
	got := truncateError(boundary)
	if len(got) > MaxErrorLength {
		t.Fatalf("len(got) = %d > %d", len(got), MaxErrorLength)
	}
	if !utf8.ValidString(got) {
		t.Fatalf("truncated string is invalid UTF-8: %q", got)
	}
	if got != strings.Repeat("a", MaxErrorLength-1) {
		t.Fatalf("unexpected boundary truncation length=%d", len(got))
	}

	bad := "before\x00middle\xff\xfeafter"
	sanitized := truncateError(bad)
	if strings.ContainsRune(sanitized, '\x00') {
		t.Fatalf("embedded NUL survived: %q", sanitized)
	}
	if !utf8.ValidString(sanitized) {
		t.Fatalf("invalid UTF-8 survived: %q", sanitized)
	}
}

func TestLeaseRenewalKeepsLongRunningJobAliveAndCancelsOnLostLease(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()

	enq, err := store.Enqueue(ctx, EnqueueOptions{Type: "long", Subject: "1", MaxAttempts: 3})
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	started := make(chan struct{})
	finish := make(chan struct{})
	w := NewWorker(store, WorkerConfig{
		Concurrency:        1,
		StaleLockDuration:  60 * time.Millisecond,
		LeaseRenewInterval: 15 * time.Millisecond,
		Logger:             quietLogger(),
	})
	w.Handle("long", func(hCtx context.Context, _ Job) error {
		close(started)
		select {
		case <-finish:
			return nil
		case <-hCtx.Done():
			return hCtx.Err()
		}
	})

	done := make(chan error, 1)
	go func() {
		_, err := w.RunOnce(ctx)
		done <- err
	}()

	<-started
	// Wait longer than StaleLockDuration; renewal must prevent Worker B from reclaiming.
	time.Sleep(100 * time.Millisecond)
	reclaimed, err := store.Claim(ctx, ClaimOptions{Limit: 1, StaleLockDuration: 60 * time.Millisecond})
	if err != nil {
		t.Fatalf("worker B Claim: %v", err)
	}
	if len(reclaimed) != 0 {
		t.Fatalf("worker B reclaimed actively renewed job: %+v", reclaimed)
	}

	close(finish)
	if err := <-done; err != nil {
		t.Fatalf("w.RunOnce: %v", err)
	}
	snap, _ := store.Get(enq.ID)
	if snap.Status != StatusDone {
		t.Fatalf("expected done after renewed long handler, got %+v", snap)
	}

	// Now verify handler context is canceled when ownership is conclusively lost.
	mem2 := NewMemoryStore()
	if _, err := mem2.Enqueue(ctx, EnqueueOptions{Type: "lost", Subject: "1", MaxAttempts: 3}); err != nil {
		t.Fatalf("Enqueue lost: %v", err)
	}
	canceledCh := make(chan bool, 1)
	started2 := make(chan struct{})
	w2 := NewWorker(mem2, WorkerConfig{
		Concurrency:        1,
		StaleLockDuration:  5 * time.Minute,
		LeaseRenewInterval: 10 * time.Millisecond,
		Logger:             quietLogger(),
	})
	w2.Handle("lost", func(hCtx context.Context, j Job) error {
		close(started2)
		select {
		case <-hCtx.Done():
			canceledCh <- true
			return hCtx.Err()
		case <-time.After(time.Second):
			canceledCh <- false
			return nil
		}
	})

	done2 := make(chan error, 1)
	go func() {
		_, err := w2.RunOnce(ctx)
		done2 <- err
	}()

	<-started2
	// Simulate another worker reclaiming the job by forcing a stale claim in the future.
	if _, err := mem2.Claim(ctx, ClaimOptions{Limit: 1, Now: time.Now().UTC().Add(10 * time.Minute), StaleLockDuration: 5 * time.Minute}); err != nil {
		t.Fatalf("force reclaim: %v", err)
	}
	if canceled := <-canceledCh; !canceled {
		t.Fatal("handler context was not canceled after ErrLeaseLost during renewal")
	}
	if err := <-done2; !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost from w2.RunOnce, got %v", err)
	}
}

func TestFailedOwnershipReturnsErrLeaseLostAndSkipsDeadLetterHook(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	store := NewMemoryStore(WithMemoryClock(clock))

	enq, _ := store.Enqueue(ctx, EnqueueOptions{Type: "job", Subject: "1", MaxAttempts: 3})
	started := make(chan struct{})
	proceed := make(chan struct{})
	var hookFired atomic.Int32

	wA := NewWorker(store, WorkerConfig{
		Concurrency:        1,
		StaleLockDuration:  5 * time.Minute,
		LeaseRenewInterval: -1,
		Clock:              clock,
		Logger:             quietLogger(),
	})
	wA.Handle("job", func(_ context.Context, _ Job) error {
		close(started)
		<-proceed
		return DeadLetter(errors.New("stale worker terminal error"))
	})
	wA.OnDeadLetter(func(_ context.Context, _ Job, _ error) {
		hookFired.Add(1)
	})

	doneA := make(chan error, 1)
	go func() {
		_, err := wA.RunOnce(ctx)
		doneA <- err
	}()

	<-started
	clockMu.Lock()
	now = now.Add(6 * time.Minute)
	clockMu.Unlock()

	// Worker B reclaims the stale job.
	bClaimed, err := store.Claim(ctx, ClaimOptions{Limit: 1, Now: clock(), StaleLockDuration: 5 * time.Minute})
	if err != nil || len(bClaimed) != 1 || bClaimed[0].LeaseVersion != 2 {
		t.Fatalf("Worker B reclaim failed: %+v %v", bClaimed, err)
	}

	// Worker A finishes with DeadLetter -> must get ErrLeaseLost, NOT fire hook,
	// and NOT disturb Worker B's running lease.
	close(proceed)
	if err := <-doneA; !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("Worker A RunOnce = %v, want ErrLeaseLost", err)
	}
	if hookFired.Load() != 0 {
		t.Fatalf("OnDeadLetter fired falsely on lost lease: count=%d", hookFired.Load())
	}

	snap, _ := store.Get(enq.ID)
	if snap.Status != StatusRunning || snap.LeaseVersion != 2 {
		t.Fatalf("Worker B lease disturbed: %+v", snap)
	}
}

func TestFixedClockLeaseVersionPreventsStaleOverwrite(t *testing.T) {
	ctx := context.Background()
	fixed := time.Date(2026, 12, 13, 13, 0, 0, 0, time.UTC)
	store := NewMemoryStore(WithMemoryClock(func() time.Time { return fixed }))

	enq, _ := store.Enqueue(ctx, EnqueueOptions{Type: "same-ts", Subject: "1"})
	lease1, err := store.Claim(ctx, ClaimOptions{Limit: 1, Now: fixed})
	if err != nil || len(lease1) != 1 {
		t.Fatalf("Claim 1: %+v %v", lease1, err)
	}
	if err := store.Defer(ctx, lease1[0], fixed, fixed); err != nil {
		t.Fatalf("Defer: %v", err)
	}

	// Reclaim at the EXACT same timestamp: LockedAt is equal, LeaseVersion incremented.
	lease2, err := store.Claim(ctx, ClaimOptions{Limit: 1, Now: fixed})
	if err != nil || len(lease2) != 1 {
		t.Fatalf("Claim 2: %+v %v", lease2, err)
	}
	if lease2[0].LeaseVersion <= lease1[0].LeaseVersion {
		t.Fatalf("expected monotonic LeaseVersion: v1=%d v2=%d", lease1[0].LeaseVersion, lease2[0].LeaseVersion)
	}

	// Stale acknowledgment carrying lease 1 MUST fail with ErrLeaseLost.
	if err := store.Complete(ctx, lease1[0], fixed); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("stale lease 1 Complete = %v, want ErrLeaseLost", err)
	}
	snap, _ := store.Get(enq.ID)
	if snap.Status != StatusRunning || snap.LeaseVersion != lease2[0].LeaseVersion {
		t.Fatalf("lease 2 was clobbered by lease 1: %+v", snap)
	}

	// Active lease 2 completes cleanly.
	if err := store.Complete(ctx, lease2[0], fixed); err != nil {
		t.Fatalf("lease 2 Complete: %v", err)
	}
}

func TestRunOnceCancellationDoesNotDispatchRemainingJobs(t *testing.T) {
	store := NewMemoryStore()
	bg := context.Background()

	var ids []string
	for i := 0; i < 4; i++ {
		j, _ := store.Enqueue(bg, EnqueueOptions{Type: "step", Subject: fmt.Sprintf("%d", i)})
		ids = append(ids, j.ID)
	}

	ctx, cancel := context.WithCancel(bg)
	started := make(chan struct{})
	release := make(chan struct{})
	var ran atomic.Int32

	w := NewWorker(store, WorkerConfig{
		Concurrency: 1,
		BatchSize:   4,
		Logger:      quietLogger(),
	})
	w.Handle("step", func(_ context.Context, _ Job) error {
		if ran.Add(1) == 1 {
			close(started)
			<-release
		}
		return nil
	})

	done := make(chan error, 1)
	go func() {
		_, err := w.RunOnce(ctx)
		done <- err
	}()

	<-started
	cancel()
	close(release)

	err := <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("RunOnce err = %v, want context.Canceled", err)
	}
	if ran.Load() != 1 {
		t.Fatalf("expected only 1 handler to run before cancellation, got %d", ran.Load())
	}

	queuedUntouched := 0
	for _, id := range ids {
		snap, _ := store.Get(id)
		if snap.Status == StatusQueued && snap.Attempts == 0 {
			queuedUntouched++
		}
	}
	if queuedUntouched != 3 {
		t.Fatalf("expected 3 untouched queued jobs with 0 attempts, got %d", queuedUntouched)
	}

	// MemoryStore.Claim must also honor context cancellation directly.
	if _, err := store.Claim(ctx, ClaimOptions{Limit: 1}); !errors.Is(err, context.Canceled) {
		t.Fatalf("MemoryStore.Claim on canceled ctx = %v, want context.Canceled", err)
	}
}

func TestWorkerSharedConcurrencyLimitAcrossInvocations(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	for i := 0; i < 12; i++ {
		if _, err := store.Enqueue(ctx, EnqueueOptions{Type: "work"}); err != nil {
			t.Fatalf("Enqueue %d: %v", i, err)
		}
	}

	var active atomic.Int32
	var maxActive atomic.Int32
	var totalRan atomic.Int32

	w := NewWorker(store, WorkerConfig{
		Concurrency: 2,
		BatchSize:   4,
		Logger:      quietLogger(),
	})
	w.Handle("work", func(_ context.Context, _ Job) error {
		cur := active.Add(1)
		for {
			prev := maxActive.Load()
			if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
		active.Add(-1)
		totalRan.Add(1)
		return nil
	})

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := w.RunOnce(ctx); err != nil {
				t.Errorf("concurrent RunOnce error: %v", err)
			}
		}()
	}
	wg.Wait()

	if maxActive.Load() > 2 {
		t.Fatalf("observed active concurrency %d exceeded configured limit 2", maxActive.Load())
	}
	if totalRan.Load() != 12 {
		t.Fatalf("expected all 12 jobs processed, got %d", totalRan.Load())
	}
}

func TestStartDrainsSaturatedQueueWithoutWaitingPollInterval(t *testing.T) {
	store := NewMemoryStore()
	for i := 0; i < 8; i++ {
		if _, err := store.Enqueue(context.Background(), EnqueueOptions{Type: "fast"}); err != nil {
			t.Fatalf("Enqueue %d: %v", i, err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var doneCount atomic.Int32
	allDone := make(chan struct{})

	w := NewWorker(store, WorkerConfig{
		Concurrency:  2,
		BatchSize:    2,
		PollInterval: 10 * time.Second,
		Logger:       quietLogger(),
	})
	w.Handle("fast", func(_ context.Context, _ Job) error {
		time.Sleep(5 * time.Millisecond)
		if doneCount.Add(1) == 8 {
			close(allDone)
		}
		return nil
	})

	errCh := make(chan error, 1)
	go func() {
		errCh <- w.Start(ctx)
	}()

	select {
	case <-allDone:
	case <-time.After(1 * time.Second):
		t.Fatalf("saturated worker stalled on PollInterval; completed only %d/8 jobs", doneCount.Load())
	}
	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("Start shutdown error: %v", err)
	}
}

func TestDeadLetterPrecedenceAndTypedNilSchedulingErrors(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 13, 14, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	store := NewMemoryStore(WithMemoryClock(clock))

	var dlCount atomic.Int32
	w := NewWorker(store, WorkerConfig{
		Concurrency: 4,
		Clock:       clock,
		Logger:      quietLogger(),
	})
	w.OnDeadLetter(func(_ context.Context, _ Job, _ error) {
		dlCount.Add(1)
	})

	w.Handle("dl-defer", func(_ context.Context, _ Job) error {
		return DeadLetter(Defer(now.Add(time.Hour), "should not defer"))
	})
	w.Handle("dl-resched-wrapped", func(_ context.Context, _ Job) error {
		return fmt.Errorf("outer: %w", DeadLetter(Reschedule(now.Add(time.Hour), nil, "should not resched")))
	})
	w.Handle("nil-defer", func(_ context.Context, _ Job) error {
		var err *DeferError
		return err
	})
	w.Handle("nil-resched", func(_ context.Context, _ Job) error {
		var err *RescheduleError
		return err
	})
	w.Handle("nil-dl", func(_ context.Context, _ Job) error {
		var err *DeadLetterError
		return err
	})

	j1, _ := store.Enqueue(ctx, EnqueueOptions{Type: "dl-defer", MaxAttempts: 5})
	j2, _ := store.Enqueue(ctx, EnqueueOptions{Type: "dl-resched-wrapped", MaxAttempts: 5})
	j3, _ := store.Enqueue(ctx, EnqueueOptions{Type: "nil-defer", MaxAttempts: 3})
	j4, _ := store.Enqueue(ctx, EnqueueOptions{Type: "nil-resched", MaxAttempts: 3})
	j5, _ := store.Enqueue(ctx, EnqueueOptions{Type: "nil-dl", MaxAttempts: 3})

	n, err := w.Drain(ctx, 5)
	if err != nil || n != 5 {
		t.Fatalf("Drain = (%d, %v), want (5, nil)", n, err)
	}
	if dlCount.Load() != 2 {
		t.Fatalf("expected 2 dead-letter hook calls, got %d", dlCount.Load())
	}

	for _, id := range []string{j1.ID, j2.ID} {
		snap, _ := store.Get(id)
		if snap.Status != StatusFailed {
			t.Fatalf("expected DeadLetter wrapper job %s failed, got %+v", id, snap)
		}
	}
	for _, id := range []string{j3.ID, j4.ID, j5.ID} {
		snap, _ := store.Get(id)
		if snap.Status != StatusQueued || snap.Attempts != 1 {
			t.Fatalf("expected typed-nil error job %s retried without panic, got %+v", id, snap)
		}
	}
}

type reentrantPayload struct {
	store Store
}

func (p reentrantPayload) MarshalJSON() ([]byte, error) {
	rows, err := p.store.Counts(context.Background())
	if err != nil {
		return nil, err
	}
	return json.Marshal(map[string]int{"rows": len(rows)})
}

func TestMemoryStoreReEntrantMarshalerNoDeadlock(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()

	done := make(chan error, 1)
	go func() {
		j, err := store.Enqueue(ctx, EnqueueOptions{
			Type:    "reentrant",
			Payload: reentrantPayload{store: store},
		})
		if err != nil {
			done <- err
			return
		}
		claimed, err := store.Claim(ctx, ClaimOptions{Limit: 1})
		if err != nil || len(claimed) != 1 {
			done <- fmt.Errorf("claim failed: %d %v", len(claimed), err)
			return
		}
		if err := store.Reschedule(ctx, claimed[0], time.Now().UTC(), reentrantPayload{store: store}, time.Now().UTC()); err != nil {
			done <- err
			return
		}
		if _, ok := store.Get(j.ID); !ok {
			done <- errors.New("job missing after reschedule")
			return
		}
		done <- nil
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("reentrant marshaler failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("deadlock detected while marshaling payload against MemoryStore")
	}
}

func TestConfigTypesDefensiveCopyRaceFree(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	origTypes := []string{"alpha"}
	w := NewWorker(store, WorkerConfig{
		Types:  origTypes,
		Logger: quietLogger(),
	})
	w.Handle("alpha", func(_ context.Context, _ Job) error { return nil })
	w.Handle("beta", func(_ context.Context, _ Job) error { return nil })

	// Mutate caller slice immediately after NewWorker.
	origTypes[0] = "beta"
	snapCfg := w.Config()
	snapCfg.Types[0] = "beta"

	if got := w.Config().Types; len(got) != 1 || got[0] != "alpha" {
		t.Fatalf("worker Types mutated via external slice: %v", got)
	}

	if _, err := store.Enqueue(ctx, EnqueueOptions{Type: "beta", Subject: "1"}); err != nil {
		t.Fatalf("Enqueue beta: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			c := w.Config()
			c.Types[0] = "mutated"
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			if n, err := w.RunOnce(ctx); err != nil || n != 0 {
				t.Errorf("unexpected beta claim: n=%d err=%v", n, err)
			}
		}
	}()
	wg.Wait()
}

func TestPackageRegistrationRequiresBackendAndCLIOptions(t *testing.T) {
	baseEnv := func(extra map[string]string) *config.Env {
		m := map[string]string{
			"APP_ENV":        "testing",
			"APP_KEY":        "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
			"SESSION_DRIVER": "memory",
			"CACHE_STORE":    "memory",
		}
		for k, v := range extra {
			m[k] = v
		}
		return config.NewEnv(m)
	}

	// Missing backend must fail registration.
	env := baseEnv(nil)
	_, err := laravel.New(laravel.Options{
		Env:      env,
		Config:   config.FromEnv(env),
		Packages: []laravel.Package{New()},
	})
	if !errors.Is(err, ErrStoreNotConfigured) {
		t.Fatalf("missing backend laravel.New = %v, want ErrStoreNotConfigured", err)
	}

	// Explicit PGQUEUE_ALLOW_MEMORY=true succeeds.
	envMem := baseEnv(map[string]string{"PGQUEUE_ALLOW_MEMORY": "true"})
	pkgImplicit := New()
	app, err := laravel.New(laravel.Options{
		Env:      envMem,
		Config:   config.FromEnv(envMem),
		Packages: []laravel.Package{pkgImplicit},
	})
	if err != nil {
		t.Fatalf("PGQUEUE_ALLOW_MEMORY registration failed: %v", err)
	}
	defer func() { _ = app.Close() }()

	// Defensive copy on Package.Config().Types.
	pkgTyped := New(func(c *Config) {
		c.AllowMemoryStore = true
		c.Types = []string{"a"}
	})
	appTyped, err := laravel.New(laravel.Options{
		Env:      env,
		Config:   config.FromEnv(env),
		Packages: []laravel.Package{pkgTyped},
	})
	if err != nil {
		t.Fatalf("pkgTyped registration failed: %v", err)
	}
	defer func() { _ = appTyped.Close() }()
	cSnap := pkgTyped.Config()
	cSnap.Types[0] = "z"
	if pkgTyped.Config().Types[0] != "a" {
		t.Fatalf("Package.Config().Types was mutated: %v", pkgTyped.Config().Types)
	}

	// CLI concurrency override updates implicit BatchSize, preserves explicit BatchSize.
	cmdImplicit := &workCommand{pkg: pkgImplicit, concurrency: 16}
	wImplicit := cmdImplicit.buildWorker()
	if wImplicit.Config().Concurrency != 16 || wImplicit.Config().BatchSize != 16 {
		t.Fatalf("implicit BatchSize not updated with --concurrency=16: %+v", wImplicit.Config())
	}

	pkgExplicit := New(func(c *Config) {
		c.Store = NewMemoryStore()
		c.Concurrency = 4
		c.BatchSize = 20
	})
	appExp, err := laravel.New(laravel.Options{
		Env:      env,
		Config:   config.FromEnv(env),
		Packages: []laravel.Package{pkgExplicit},
	})
	if err != nil {
		t.Fatalf("pkgExplicit registration failed: %v", err)
	}
	defer func() { _ = appExp.Close() }()

	cmdExplicit := &workCommand{pkg: pkgExplicit, concurrency: 12}
	wExplicit := cmdExplicit.buildWorker()
	if wExplicit.Config().Concurrency != 12 || wExplicit.Config().BatchSize != 20 {
		t.Fatalf("explicit BatchSize was overwritten: %+v", wExplicit.Config())
	}

	// Standalone CLI worker refuses process-local MemoryStore without AllowMemoryStore.
	var out bytes.Buffer
	standalone := &workCommand{pkg: pkgExplicit}
	if err := standalone.Run(context.Background(), console.New(strings.NewReader(""), &out, &out)); err == nil {
		t.Fatal("expected standalone pgqueue:work to refuse MemoryStore without AllowMemoryStore")
	}
}

func TestTableNameLengthBoundaryAndSchemaSQL(t *testing.T) {
	maxName := strings.Repeat("a", maxPostgresIdentifierLen-len(longestIndexSuffix))
	ddl, err := SchemaSQL(maxName)
	if err != nil {
		t.Fatalf("max-length (%d) table name failed: %v", len(maxName), err)
	}
	if !strings.Contains(ddl, `"leaseVersion" bigint DEFAULT 0 NOT NULL`) {
		t.Fatalf("SchemaSQL missing leaseVersion column:\n%s", ddl)
	}
	if !strings.Contains(ddl, `ALTER TABLE "`+maxName+`" ADD COLUMN IF NOT EXISTS "leaseVersion"`) {
		t.Fatalf("SchemaSQL missing idempotent leaseVersion ALTER TABLE:\n%s", ddl)
	}
	if len(maxName+longestIndexSuffix) != 63 {
		t.Fatalf("expected boundary index length 63, got %d", len(maxName+longestIndexSuffix))
	}

	tooLong := maxName + "x"
	if _, err := ValidateTableName(tooLong); !errors.Is(err, ErrInvalidTableName) {
		t.Fatalf("table name len %d expected ErrInvalidTableName, got %v", len(tooLong), err)
	}
}

func TestDrainLimitReachedError(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	for i := 0; i < 6; i++ {
		if _, err := store.Enqueue(ctx, EnqueueOptions{Type: "item"}); err != nil {
			t.Fatalf("Enqueue %d: %v", i, err)
		}
	}
	w := NewWorker(store, WorkerConfig{
		Concurrency: 2,
		BatchSize:   2,
		Logger:      quietLogger(),
	})
	w.Handle("item", func(_ context.Context, _ Job) error { return nil })

	// 2 ticks * batch 2 = 4 jobs processed, 2 remaining -> ErrDrainLimitReached.
	n, err := w.Drain(ctx, 2)
	if !errors.Is(err, ErrDrainLimitReached) || n != 4 {
		t.Fatalf("Drain(2) = (%d, %v), want (4, ErrDrainLimitReached)", n, err)
	}

	// Perpetually rescheduling job must also hit ErrDrainLimitReached.
	store2 := NewMemoryStore()
	now := time.Date(2026, 12, 13, 15, 0, 0, 0, time.UTC)
	_, _ = store2.Enqueue(ctx, EnqueueOptions{Type: "loop", RunAt: now})
	w2 := NewWorker(store2, WorkerConfig{
		Concurrency: 1,
		BatchSize:   1,
		Clock:       func() time.Time { return now },
		Logger:      quietLogger(),
	})
	w2.Handle("loop", func(_ context.Context, _ Job) error {
		return Reschedule(now, nil, "again")
	})
	n2, err2 := w2.Drain(ctx, 3)
	if !errors.Is(err2, ErrDrainLimitReached) || n2 != 3 {
		t.Fatalf("rescheduling Drain(3) = (%d, %v), want (3, ErrDrainLimitReached)", n2, err2)
	}
}

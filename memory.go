package pgqueue

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// MemoryStore is a concurrency-safe in-memory Store matching PostgresStore's
// unique-key idempotency, stale-lock reclaim, CAS ownership, and dead-letter
// semantics. Ideal for unit tests and single-node development.
type MemoryStore struct {
	mu      sync.Mutex
	byID    map[string]*Job
	idByKey map[string]string
	nowFunc func() time.Time
}

// NewMemoryStore creates an empty MemoryStore.
func NewMemoryStore(opts ...func(*MemoryStore)) *MemoryStore {
	m := &MemoryStore{
		byID:    make(map[string]*Job),
		idByKey: make(map[string]string),
		nowFunc: func() time.Time { return time.Now().UTC() },
	}
	for _, fn := range opts {
		if fn != nil {
			fn(m)
		}
	}
	return m
}

// WithMemoryClock overrides time.Now on a MemoryStore for deterministic tests.
func WithMemoryClock(fn func() time.Time) func(*MemoryStore) {
	return func(m *MemoryStore) {
		if fn != nil {
			m.nowFunc = fn
		}
	}
}

func cloneJob(j *Job) Job {
	cp := *j
	if j.Payload != nil {
		cp.Payload = append(json.RawMessage(nil), j.Payload...)
	}
	if j.LockedAt != nil {
		t := *j.LockedAt
		cp.LockedAt = &t
	}
	if j.LastError != nil {
		s := *j.LastError
		cp.LastError = &s
	}
	return cp
}

func lockedAtMatches(a, b *time.Time) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.Equal(*b)
}

func ownsLease(stored *Job, claimed Job) bool {
	if stored == nil || stored.Status != StatusRunning {
		return false
	}
	if claimed.LeaseVersion > 0 {
		return stored.LeaseVersion == claimed.LeaseVersion
	}
	return stored.LeaseVersion == 0 && lockedAtMatches(stored.LockedAt, claimed.LockedAt)
}

// Enqueue inserts a new job or re-arms a completed/failed job with the same Key.
func (m *MemoryStore) Enqueue(ctx context.Context, opts EnqueueOptions) (Job, error) {
	if err := ctx.Err(); err != nil {
		return Job{}, err
	}

	now := m.nowFunc().UTC()
	key, payload, runAt, maxAttempts, err := normalizeEnqueue(opts, now)
	if err != nil {
		return Job{}, err
	}
	jobType := strings.TrimSpace(opts.Type)

	m.mu.Lock()
	defer m.mu.Unlock()

	if existingID, ok := m.idByKey[key]; ok {
		existing := m.byID[existingID]
		if existing.Type != jobType {
			return Job{}, fmt.Errorf("%w: key %q has type %q, got %q", ErrJobTypeMismatch, key, existing.Type, jobType)
		}
		if existing.Status == StatusDone || existing.Status == StatusFailed {
			existing.Attempts = 0
			existing.LastError = nil
			existing.LockedAt = nil
			existing.MaxAttempts = maxAttempts
			existing.Payload = payload
			existing.RunAt = runAt
			existing.Status = StatusQueued
			existing.UpdatedAt = now
		}
		return cloneJob(existing), nil
	}

	j := &Job{
		ID:          newJobID(),
		Key:         key,
		Type:        jobType,
		Status:      StatusQueued,
		Payload:     payload,
		Attempts:    0,
		MaxAttempts: maxAttempts,
		RunAt:       runAt,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	m.byID[j.ID] = j
	m.idByKey[j.Key] = j.ID
	return cloneJob(j), nil
}

// Claim leases up to opts.Limit due jobs ordered by runAt ascending, id ascending.
// Stale running jobs that have exhausted MaxAttempts are transitioned to failed
// rather than reclaimed.
func (m *MemoryStore) Claim(ctx context.Context, opts ClaimOptions) ([]Job, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	limit := opts.Limit
	if limit <= 0 {
		limit = DefaultConcurrency
	}
	now := opts.Now
	if now.IsZero() {
		now = m.nowFunc()
	}
	now = now.UTC()
	stale := opts.StaleLockDuration
	if stale <= 0 {
		stale = DefaultStaleLockDuration
	}
	staleCutoff := now.Add(-stale)

	var typeFilter map[string]struct{}
	if len(opts.Types) > 0 {
		typeFilter = make(map[string]struct{}, len(opts.Types))
		for _, t := range opts.Types {
			typeFilter[t] = struct{}{}
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	candidates := make([]*Job, 0)
	for _, j := range m.byID {
		if typeFilter != nil {
			if _, ok := typeFilter[j.Type]; !ok {
				continue
			}
		}
		if j.Status == StatusRunning && j.LockedAt != nil && j.LockedAt.Before(staleCutoff) {
			if j.Attempts >= j.MaxAttempts {
				msg := staleLockExpiredError
				j.Status = StatusFailed
				j.LockedAt = nil
				j.LastError = &msg
				j.UpdatedAt = now
				continue
			}
			if !j.RunAt.After(now) {
				candidates = append(candidates, j)
			}
			continue
		}
		if j.Status == StatusQueued && !j.RunAt.After(now) {
			candidates = append(candidates, j)
		}
	}

	sort.Slice(candidates, func(i, j int) bool {
		if !candidates[i].RunAt.Equal(candidates[j].RunAt) {
			return candidates[i].RunAt.Before(candidates[j].RunAt)
		}
		return candidates[i].ID < candidates[j].ID
	})

	if len(candidates) > limit {
		candidates = candidates[:limit]
	}
	if len(candidates) == 0 {
		return nil, nil
	}

	out := make([]Job, 0, len(candidates))
	for _, j := range candidates {
		locked := now
		j.Attempts++
		j.LeaseVersion++
		j.LockedAt = &locked
		j.Status = StatusRunning
		j.UpdatedAt = now
		out = append(out, cloneJob(j))
	}
	return out, nil
}

// Renew extends the active lease timestamp of an owned running job without
// changing its LeaseVersion.
func (m *MemoryStore) Renew(ctx context.Context, job Job, now time.Time) (Job, error) {
	if err := ctx.Err(); err != nil {
		return Job{}, err
	}
	if now.IsZero() {
		now = m.nowFunc()
	}
	now = now.UTC()

	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.byID[job.ID]
	if !ok || !ownsLease(j, job) {
		return Job{}, ErrLeaseLost
	}
	locked := now
	j.LockedAt = &locked
	j.UpdatedAt = now
	return cloneJob(j), nil
}

// Complete marks an owned running job as done.
func (m *MemoryStore) Complete(ctx context.Context, job Job, now time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if now.IsZero() {
		now = m.nowFunc()
	}
	now = now.UTC()

	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.byID[job.ID]
	if !ok || !ownsLease(j, job) {
		return ErrLeaseLost
	}
	j.LockedAt = nil
	j.Status = StatusDone
	j.UpdatedAt = now
	return nil
}

// Fail retries or dead-letters an owned running job.
func (m *MemoryStore) Fail(ctx context.Context, job Job, errMsg string, now time.Time, nextRunAt time.Time, forceDeadLetter bool) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if now.IsZero() {
		now = m.nowFunc()
	}
	now = now.UTC()

	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.byID[job.ID]
	if !ok || !ownsLease(j, job) {
		return false, ErrLeaseLost
	}
	deadLettered := forceDeadLetter || j.Attempts >= j.MaxAttempts
	msg := truncateError(errMsg)
	j.LastError = &msg
	j.LockedAt = nil
	j.UpdatedAt = now
	if deadLettered {
		j.Status = StatusFailed
	} else {
		j.Status = StatusQueued
		j.RunAt = nextRunAt.UTC()
	}
	return deadLettered, nil
}

// Defer returns an owned running job to queued without consuming an attempt.
func (m *MemoryStore) Defer(ctx context.Context, job Job, until time.Time, now time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if now.IsZero() {
		now = m.nowFunc()
	}
	now = now.UTC()

	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.byID[job.ID]
	if !ok || !ownsLease(j, job) {
		return ErrLeaseLost
	}
	attempts := j.Attempts - 1
	if attempts < 0 {
		attempts = 0
	}
	j.Attempts = attempts
	j.LockedAt = nil
	j.RunAt = until.UTC()
	j.Status = StatusQueued
	j.UpdatedAt = now
	return nil
}

// Reschedule resets attempts and updates payload/runAt for an owned running job.
func (m *MemoryStore) Reschedule(ctx context.Context, job Job, until time.Time, payload any, now time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if now.IsZero() {
		now = m.nowFunc()
	}
	now = now.UTC()
	encoded, err := encodePayload(payload)
	if err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.byID[job.ID]
	if !ok || !ownsLease(j, job) {
		return ErrLeaseLost
	}
	j.Attempts = 0
	j.LockedAt = nil
	j.Payload = encoded
	j.RunAt = until.UTC()
	j.Status = StatusQueued
	j.UpdatedAt = now
	return nil
}

// ListDeadLetter returns failed jobs ordered newest first.
func (m *MemoryStore) ListDeadLetter(ctx context.Context, limit int) ([]Job, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	if limit <= 0 {
		limit = 50
	}
	out := make([]Job, 0)
	for _, j := range m.byID {
		if j.Status == StatusFailed {
			out = append(out, cloneJob(j))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].UpdatedAt.Equal(out[j].UpdatedAt) {
			return out[i].UpdatedAt.After(out[j].UpdatedAt)
		}
		return out[i].ID < out[j].ID
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// ReplayDeadLetter moves a dead-lettered job back to queued with attempts reset to 0.
func (m *MemoryStore) ReplayDeadLetter(ctx context.Context, jobID string, runAt time.Time, now time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if now.IsZero() {
		now = m.nowFunc()
	}
	now = now.UTC()
	if runAt.IsZero() {
		runAt = now
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.byID[jobID]
	if !ok || j.Status != StatusFailed {
		return ErrJobNotFound
	}
	j.Status = StatusQueued
	j.Attempts = 0
	j.LastError = nil
	j.LockedAt = nil
	j.RunAt = runAt.UTC()
	j.UpdatedAt = now
	return nil
}

// PurgeCompleted removes completed jobs updated before olderThan.
func (m *MemoryStore) PurgeCompleted(ctx context.Context, olderThan time.Time) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	var removed int64
	for id, j := range m.byID {
		if j.Status == StatusDone && j.UpdatedAt.Before(olderThan) {
			delete(m.idByKey, j.Key)
			delete(m.byID, id)
			removed++
		}
	}
	return removed, nil
}

// Counts returns grouped counts by type and status.
func (m *MemoryStore) Counts(ctx context.Context) ([]CountRow, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	type pair struct{ t, s string }
	counts := make(map[pair]int)
	for _, j := range m.byID {
		counts[pair{j.Type, j.Status}]++
	}
	out := make([]CountRow, 0, len(counts))
	for k, c := range counts {
		out = append(out, CountRow{Type: k.t, Status: k.s, Count: c})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Type != out[j].Type {
			return out[i].Type < out[j].Type
		}
		return out[i].Status < out[j].Status
	})
	return out, nil
}

// Get returns a snapshot of a job by ID (useful in tests and diagnostics).
func (m *MemoryStore) Get(id string) (Job, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.byID[id]
	if !ok {
		return Job{}, false
	}
	return cloneJob(j), true
}

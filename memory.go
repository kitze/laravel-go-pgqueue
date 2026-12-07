package pgqueue

import (
	"context"
	"encoding/json"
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

// Enqueue inserts a new job or re-arms a completed/failed job with the same Key.
func (m *MemoryStore) Enqueue(_ context.Context, opts EnqueueOptions) (Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.nowFunc().UTC()
	key, payload, runAt, maxAttempts, err := normalizeEnqueue(opts, now)
	if err != nil {
		return Job{}, err
	}
	jobType := strings.TrimSpace(opts.Type)

	if existingID, ok := m.idByKey[key]; ok {
		existing := m.byID[existingID]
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

// Claim leases up to opts.Limit due jobs ordered by runAt ascending.
func (m *MemoryStore) Claim(_ context.Context, opts ClaimOptions) ([]Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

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

	candidates := make([]*Job, 0)
	for _, j := range m.byID {
		if typeFilter != nil {
			if _, ok := typeFilter[j.Type]; !ok {
				continue
			}
		}
		if j.RunAt.After(now) {
			continue
		}
		due := j.Status == StatusQueued || (j.Status == StatusRunning && j.LockedAt != nil && j.LockedAt.Before(staleCutoff))
		if !due {
			continue
		}
		candidates = append(candidates, j)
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
		j.LockedAt = &locked
		j.Status = StatusRunning
		j.UpdatedAt = now
		out = append(out, cloneJob(j))
	}
	return out, nil
}

// Complete marks an owned running job as done.
func (m *MemoryStore) Complete(_ context.Context, job Job, now time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if now.IsZero() {
		now = m.nowFunc()
	}
	j, ok := m.byID[job.ID]
	if !ok || j.Status != StatusRunning || !lockedAtMatches(j.LockedAt, job.LockedAt) {
		return nil
	}
	j.LockedAt = nil
	j.Status = StatusDone
	j.UpdatedAt = now.UTC()
	return nil
}

// Fail retries or dead-letters an owned running job.
func (m *MemoryStore) Fail(_ context.Context, job Job, errMsg string, now time.Time, nextRunAt time.Time, forceDeadLetter bool) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if now.IsZero() {
		now = m.nowFunc()
	}
	now = now.UTC()
	deadLettered := forceDeadLetter || job.Attempts >= job.MaxAttempts
	j, ok := m.byID[job.ID]
	if !ok || j.Status != StatusRunning || !lockedAtMatches(j.LockedAt, job.LockedAt) {
		return deadLettered, nil
	}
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
func (m *MemoryStore) Defer(_ context.Context, job Job, until time.Time, now time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if now.IsZero() {
		now = m.nowFunc()
	}
	j, ok := m.byID[job.ID]
	if !ok || j.Status != StatusRunning || !lockedAtMatches(j.LockedAt, job.LockedAt) {
		return nil
	}
	attempts := job.Attempts - 1
	if attempts < 0 {
		attempts = 0
	}
	j.Attempts = attempts
	j.LockedAt = nil
	j.RunAt = until.UTC()
	j.Status = StatusQueued
	j.UpdatedAt = now.UTC()
	return nil
}

// Reschedule resets attempts and updates payload/runAt for an owned running job.
func (m *MemoryStore) Reschedule(_ context.Context, job Job, until time.Time, payload any, now time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if now.IsZero() {
		now = m.nowFunc()
	}
	encoded, err := encodePayload(payload)
	if err != nil {
		return err
	}
	j, ok := m.byID[job.ID]
	if !ok || j.Status != StatusRunning || !lockedAtMatches(j.LockedAt, job.LockedAt) {
		return nil
	}
	j.Attempts = 0
	j.LockedAt = nil
	j.Payload = encoded
	j.RunAt = until.UTC()
	j.Status = StatusQueued
	j.UpdatedAt = now.UTC()
	return nil
}

// ListDeadLetter returns failed jobs ordered newest first.
func (m *MemoryStore) ListDeadLetter(_ context.Context, limit int) ([]Job, error) {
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
func (m *MemoryStore) ReplayDeadLetter(_ context.Context, jobID string, runAt time.Time, now time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if now.IsZero() {
		now = m.nowFunc()
	}
	if runAt.IsZero() {
		runAt = now
	}
	j, ok := m.byID[jobID]
	if !ok || j.Status != StatusFailed {
		return ErrJobNotFound
	}
	j.Status = StatusQueued
	j.Attempts = 0
	j.LastError = nil
	j.LockedAt = nil
	j.RunAt = runAt.UTC()
	j.UpdatedAt = now.UTC()
	return nil
}

// PurgeCompleted removes completed jobs updated before olderThan.
func (m *MemoryStore) PurgeCompleted(_ context.Context, olderThan time.Time) (int64, error) {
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
func (m *MemoryStore) Counts(_ context.Context) ([]CountRow, error) {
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

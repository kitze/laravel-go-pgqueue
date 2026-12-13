// Package pgqueue provides a zero-Redis PostgreSQL SKIP LOCKED durable job queue
// with idempotency keys, exponential backoff, retry caps, dead-letter handling,
// a graceful goroutine worker pool, and Laravel for Go package integration.
package pgqueue

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	mathrand "math/rand/v2"
	"strings"
	"time"
	"unicode/utf8"
)

// Job lifecycle statuses stored in the queue table.
const (
	StatusQueued  = "queued"
	StatusRunning = "running"
	StatusDone    = "done"
	StatusFailed  = "failed" // Dead-lettered after exhausting retries or explicit dead-lettering.
)

// Default queue and worker tuning values.
const (
	DefaultTableName         = "jobs"
	DefaultMaxAttempts       = 3
	DefaultStaleLockDuration = 10 * time.Minute
	DefaultPollInterval      = 2 * time.Second
	DefaultConcurrency       = 4
	DefaultShutdownTimeout   = 30 * time.Second
	DefaultBackoffBase       = 5 * time.Second
	DefaultBackoffMax        = 30 * time.Minute
	MaxErrorLength           = 1000
)

var (
	// ErrInvalidTableName is returned when a custom table name contains unsafe SQL characters.
	ErrInvalidTableName = errors.New("pgqueue: invalid table name")
	// ErrEmptyJobType is returned when enqueuing a job without a Type.
	ErrEmptyJobType = errors.New("pgqueue: job type is required")
	// ErrJobNotFound is returned when a requested job ID does not exist.
	ErrJobNotFound = errors.New("pgqueue: job not found")
	// ErrNoHandler is returned when no handler is registered for a claimed job type.
	ErrNoHandler = errors.New("pgqueue: no handler registered for job type")
	// ErrNoHandlers is returned when a worker attempts to claim jobs without any registered handlers.
	ErrNoHandlers = errors.New("pgqueue: no job handlers registered")
	// ErrJobTypeMismatch is returned when enqueuing with an existing key that belongs to a different job type.
	ErrJobTypeMismatch = errors.New("pgqueue: job key already exists with a different type")
	// ErrLeaseLost is returned when a worker attempts to update or renew a job lease it no longer owns.
	ErrLeaseLost = errors.New("pgqueue: job lease lost")
	// ErrStoreNotConfigured is returned when Package.Register is called without Pool, Store, or AllowMemoryStore.
	ErrStoreNotConfigured = errors.New("pgqueue: neither Pool nor Store is configured")
	// ErrDrainLimitReached is returned when Drain reaches maxTicks without observing an empty queue.
	ErrDrainLimitReached = errors.New("pgqueue: drain reached max ticks with due jobs remaining")
)

const staleLockExpiredError = "stale lock expired after max attempts"

// Job represents a single durable job row.
type Job struct {
	ID           string          `json:"id"`
	Key          string          `json:"key"`
	Type         string          `json:"type"`
	Status       string          `json:"status"`
	Payload      json.RawMessage `json:"payload"`
	Attempts     int             `json:"attempts"`
	MaxAttempts  int             `json:"maxAttempts"`
	RunAt        time.Time       `json:"runAt"`
	LockedAt     *time.Time      `json:"lockedAt,omitempty"`
	LeaseVersion int64           `json:"leaseVersion,omitempty"`
	LastError    *string         `json:"lastError,omitempty"`
	CreatedAt    time.Time       `json:"createdAt"`
	UpdatedAt    time.Time       `json:"updatedAt"`
}

// DecodePayload unmarshals j.Payload into dst.
func (j Job) DecodePayload(dst any) error {
	if len(j.Payload) == 0 {
		return nil
	}
	return json.Unmarshal(j.Payload, dst)
}

// EnqueueOptions configures a job insertion or idempotent re-arm.
type EnqueueOptions struct {
	// Type identifies which worker handler processes the job (required).
	Type string
	// Subject is combined with Type as "<Type>:<Subject>" when Key is empty.
	Subject string
	// Key is the unique idempotency key. If both Key and Subject are empty, a
	// unique random key is generated so each enqueue creates a distinct job.
	Key string
	// Payload is JSON-marshaled into the job's jsonb payload column.
	// Raw json.RawMessage / []byte JSON values are preserved directly.
	Payload any
	// RunAt schedules when the job becomes eligible to run. Zero defaults to now.
	RunAt time.Time
	// MaxAttempts caps total delivery attempts before moving to dead-letter
	// ("failed"). Zero defaults to DefaultMaxAttempts (3).
	MaxAttempts int
}

// ClaimOptions controls a batch claim query.
type ClaimOptions struct {
	// Types filters claimed jobs to these types. Empty claims any job type.
	Types []string
	// Limit is the maximum number of jobs to claim in one transaction.
	Limit int
	// Now is the reference timestamp for due checks and lock stamping.
	Now time.Time
	// StaleLockDuration controls when a "running" job with an old lockedAt
	// timestamp is considered abandoned and eligible for reclaim.
	StaleLockDuration time.Duration
}

// CountRow summarizes job counts grouped by type and status.
type CountRow struct {
	Type   string `json:"type"`
	Status string `json:"status"`
	Count  int    `json:"count"`
}

// Store abstracts durable job queue persistence (PostgresStore or MemoryStore).
type Store interface {
	Enqueue(ctx context.Context, opts EnqueueOptions) (Job, error)
	Claim(ctx context.Context, opts ClaimOptions) ([]Job, error)
	Complete(ctx context.Context, job Job, now time.Time) error
	Fail(ctx context.Context, job Job, errMsg string, now time.Time, nextRunAt time.Time, forceDeadLetter bool) (deadLettered bool, err error)
	Defer(ctx context.Context, job Job, until time.Time, now time.Time) error
	Reschedule(ctx context.Context, job Job, until time.Time, payload any, now time.Time) error
	ListDeadLetter(ctx context.Context, limit int) ([]Job, error)
	ReplayDeadLetter(ctx context.Context, jobID string, runAt time.Time, now time.Time) error
	PurgeCompleted(ctx context.Context, olderThan time.Time) (int64, error)
	Counts(ctx context.Context) ([]CountRow, error)
}

// LeaseRenewer is an optional Store extension that extends active job leases
// while long-running handlers execute. Both PostgresStore and MemoryStore
// implement LeaseRenewer.
type LeaseRenewer interface {
	Renew(ctx context.Context, job Job, now time.Time) (Job, error)
}

// BackoffFunc computes the retry delay after a failed attempt (1-indexed).
type BackoffFunc func(attempt int) time.Duration

// ExponentialBackoff returns a deterministic exponential backoff:
// base * 2^(attempt-1), clamped to maxDelay.
func ExponentialBackoff(base, maxDelay time.Duration) BackoffFunc {
	if base <= 0 {
		base = DefaultBackoffBase
	}
	if maxDelay < base {
		maxDelay = base
	}
	return func(attempt int) time.Duration {
		if attempt <= 1 {
			return base
		}
		shift := attempt - 1
		if shift > 30 {
			return maxDelay
		}
		mult := float64(uint64(1) << shift)
		scaled := float64(base) * mult
		if scaled >= float64(maxDelay) || scaled <= 0 {
			return maxDelay
		}
		d := time.Duration(scaled)
		if d <= 0 || d > maxDelay {
			return maxDelay
		}
		return d
	}
}

// ExponentialBackoffWithJitter adds +/- jitterFraction (clamped to [0, 0.5])
// symmetric random jitter to ExponentialBackoff to avoid thundering-herd retries.
func ExponentialBackoffWithJitter(base, maxDelay time.Duration, jitterFraction float64) BackoffFunc {
	det := ExponentialBackoff(base, maxDelay)
	if jitterFraction < 0 {
		jitterFraction = 0
	}
	if jitterFraction > 0.5 {
		jitterFraction = 0.5
	}
	return func(attempt int) time.Duration {
		d := det(attempt)
		if jitterFraction == 0 {
			return d
		}
		// Scale by [1 - jitterFraction, 1 + jitterFraction]
		factor := 1.0 + (mathrand.Float64()*2.0-1.0)*jitterFraction
		out := time.Duration(math.Round(float64(d) * factor))
		if out < 0 {
			return 0
		}
		if maxDelay > 0 && out > maxDelay {
			return maxDelay
		}
		return out
	}
}

// DeadLetterError wraps an error to instruct the worker to move the job straight
// to dead-letter ("failed") without consuming further retries.
type DeadLetterError struct {
	Err error
}

func (e *DeadLetterError) Error() string {
	if e == nil || e.Err == nil {
		return "dead-lettered"
	}
	return e.Err.Error()
}

func (e *DeadLetterError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// DeadLetter marks err as non-retryable so the worker dead-letters the job immediately.
func DeadLetter(err error) error {
	if err == nil {
		return &DeadLetterError{Err: errors.New("dead-lettered")}
	}
	return &DeadLetterError{Err: err}
}

// DeferError instructs the worker to put the job back into the queue until Until
// without consuming an attempt (for rate-limits, external gates, or paused queues).
type DeferError struct {
	Until  time.Time
	Reason string
}

func (e *DeferError) Error() string {
	if e == nil {
		return "deferred"
	}
	if e.Reason != "" {
		return fmt.Sprintf("deferred until %s: %s", e.Until.UTC().Format(time.RFC3339), e.Reason)
	}
	return fmt.Sprintf("deferred until %s", e.Until.UTC().Format(time.RFC3339))
}

// Defer returns a DeferError that re-queues the job at until without spending an attempt.
func Defer(until time.Time, reason string) error {
	return &DeferError{Until: until, Reason: reason}
}

// RescheduleError instructs the worker to reset attempts to 0, replace Payload,
// and re-queue the job at Until.
type RescheduleError struct {
	Until   time.Time
	Payload any
	Reason  string
}

func (e *RescheduleError) Error() string {
	if e == nil {
		return "rescheduled"
	}
	if e.Reason != "" {
		return fmt.Sprintf("rescheduled for %s: %s", e.Until.UTC().Format(time.RFC3339), e.Reason)
	}
	return fmt.Sprintf("rescheduled for %s", e.Until.UTC().Format(time.RFC3339))
}

// Reschedule returns a RescheduleError that resets attempts and updates the job payload.
func Reschedule(until time.Time, payload any, reason string) error {
	return &RescheduleError{Until: until, Payload: payload, Reason: reason}
}

func newJobID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("job_%d", time.Now().UnixNano())
	}
	return "job_" + hex.EncodeToString(b)
}

func escapeKeyType(jobType string) string {
	if !strings.ContainsAny(jobType, `\:`) {
		return jobType
	}
	var b strings.Builder
	b.Grow(len(jobType) + 4)
	for i := 0; i < len(jobType); i++ {
		if jobType[i] == '\\' || jobType[i] == ':' {
			b.WriteByte('\\')
		}
		b.WriteByte(jobType[i])
	}
	return b.String()
}

func normalizeEnqueue(opts EnqueueOptions, now time.Time) (key string, payload json.RawMessage, runAt time.Time, maxAttempts int, err error) {
	jobType := strings.TrimSpace(opts.Type)
	if jobType == "" {
		return "", nil, time.Time{}, 0, ErrEmptyJobType
	}
	key = strings.TrimSpace(opts.Key)
	if key == "" {
		escapedType := escapeKeyType(jobType)
		if sub := strings.TrimSpace(opts.Subject); sub != "" {
			key = escapedType + ":" + sub
		} else {
			key = escapedType + ":" + newJobID()
		}
	}
	payload, err = encodePayload(opts.Payload)
	if err != nil {
		return "", nil, time.Time{}, 0, err
	}
	runAt = opts.RunAt
	if runAt.IsZero() {
		runAt = now
	}
	maxAttempts = opts.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = DefaultMaxAttempts
	}
	return key, payload, runAt.UTC(), maxAttempts, nil
}

func encodePayload(p any) (json.RawMessage, error) {
	if p == nil {
		return json.RawMessage(`{}`), nil
	}
	switch v := p.(type) {
	case json.RawMessage:
		if len(v) == 0 {
			return json.RawMessage(`{}`), nil
		}
		if !json.Valid(v) {
			return nil, errors.New("pgqueue: payload is not valid JSON")
		}
		out := make(json.RawMessage, len(v))
		copy(out, v)
		return out, nil
	case []byte:
		if len(v) == 0 {
			return json.RawMessage(`{}`), nil
		}
		if !json.Valid(v) {
			return nil, errors.New("pgqueue: payload bytes are not valid JSON")
		}
		out := make(json.RawMessage, len(v))
		copy(out, v)
		return out, nil
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return nil, fmt.Errorf("pgqueue: marshal payload: %w", err)
		}
		return json.RawMessage(b), nil
	}
}

func truncateError(msg string) string {
	msg = strings.ReplaceAll(msg, "\x00", "?")
	msg = strings.ToValidUTF8(msg, "?")
	if len(msg) <= MaxErrorLength {
		return msg
	}
	n := MaxErrorLength
	for n > 0 && !utf8.RuneStart(msg[n]) {
		n--
	}
	return msg[:n]
}

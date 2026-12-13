package pgqueue

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	maxPostgresIdentifierLen = 63
	longestIndexSuffix       = "_type_status_runAt_idx"
	maxEnqueueConflictTries  = 5
)

var validTableNameRe = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// Execer is satisfied by *pgxpool.Pool, *pgx.Conn, and pgx.Tx so callers can
// enqueue jobs atomically inside an existing database transaction.
type Execer interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// ValidateTableName checks that tableName is a safe unquoted PostgreSQL identifier
// short enough to avoid 63-byte identifier truncation on generated index names.
func ValidateTableName(tableName string) (string, error) {
	name := strings.TrimSpace(tableName)
	if name == "" {
		return DefaultTableName, nil
	}
	if !validTableNameRe.MatchString(name) {
		return "", fmt.Errorf("%w: %q", ErrInvalidTableName, tableName)
	}
	if len(name)+len(longestIndexSuffix) > maxPostgresIdentifierLen {
		return "", fmt.Errorf("%w: %q exceeds max length %d for index naming", ErrInvalidTableName, tableName, maxPostgresIdentifierLen-len(longestIndexSuffix))
	}
	return name, nil
}

// SchemaSQL returns idempotent PostgreSQL DDL creating the queue table and
// indexes required for high-throughput SKIP LOCKED claiming and key deduplication.
func SchemaSQL(tableName string) (string, error) {
	name, err := ValidateTableName(tableName)
	if err != nil {
		return "", err
	}
	quoted := `"` + name + `"`
	return fmt.Sprintf(`
CREATE TABLE IF NOT EXISTS %s (
	"id" text PRIMARY KEY NOT NULL,
	"key" text NOT NULL,
	"type" text NOT NULL,
	"status" text DEFAULT 'queued' NOT NULL,
	"payload" jsonb DEFAULT '{}'::jsonb NOT NULL,
	"attempts" integer DEFAULT 0 NOT NULL,
	"maxAttempts" integer DEFAULT 3 NOT NULL,
	"runAt" timestamp(3) with time zone NOT NULL,
	"lockedAt" timestamp(3) with time zone,
	"leaseVersion" bigint DEFAULT 0 NOT NULL,
	"lastError" text,
	"createdAt" timestamp(3) with time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
	"updatedAt" timestamp(3) with time zone NOT NULL
);
ALTER TABLE %s ADD COLUMN IF NOT EXISTS "leaseVersion" bigint DEFAULT 0 NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS "%s_key_key" ON %s USING btree ("key");
CREATE INDEX IF NOT EXISTS "%s_status_runAt_idx" ON %s USING btree ("status", "runAt");
CREATE INDEX IF NOT EXISTS "%s_type_status_runAt_idx" ON %s USING btree ("type", "status", "runAt");
`, quoted, quoted, name, quoted, name, quoted, name, quoted), nil
}

// PostgresStore implements Store on top of PostgreSQL using SELECT ... FOR UPDATE SKIP LOCKED.
type PostgresStore struct {
	pool      *pgxpool.Pool
	tableName string
	quoted    string
	nowFunc   func() time.Time
}

// PostgresOption configures a PostgresStore.
type PostgresOption func(*PostgresStore)

// WithTableName sets a custom table name (defaults to "jobs").
func WithTableName(name string) PostgresOption {
	return func(s *PostgresStore) {
		s.tableName = name
	}
}

// WithClock overrides time.Now for deterministic timestamps in tests.
func WithClock(fn func() time.Time) PostgresOption {
	return func(s *PostgresStore) {
		if fn != nil {
			s.nowFunc = fn
		}
	}
}

// NewPostgresStore creates a PostgresStore backed by pool.
func NewPostgresStore(pool *pgxpool.Pool, opts ...PostgresOption) (*PostgresStore, error) {
	s := &PostgresStore{
		pool:      pool,
		tableName: DefaultTableName,
		nowFunc:   func() time.Time { return time.Now().UTC() },
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	name, err := ValidateTableName(s.tableName)
	if err != nil {
		return nil, err
	}
	s.tableName = name
	s.quoted = `"` + name + `"`
	return s, nil
}

// TableName returns the validated SQL table name used by this store.
func (s *PostgresStore) TableName() string { return s.tableName }

// Migrate runs the idempotent queue table and index DDL against PostgreSQL.
func (s *PostgresStore) Migrate(ctx context.Context) error {
	if s.pool == nil {
		return errors.New("pgqueue: postgres pool is nil")
	}
	ddl, err := SchemaSQL(s.tableName)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, ddl)
	return err
}

const jobSelectCols = `"id", "key", "type", "status", "payload", "attempts", "maxAttempts", "runAt", "lockedAt", "leaseVersion", "lastError", "createdAt", "updatedAt"`

func scanJob(row interface{ Scan(dest ...any) error }) (Job, error) {
	var j Job
	err := row.Scan(
		&j.ID, &j.Key, &j.Type, &j.Status, &j.Payload, &j.Attempts, &j.MaxAttempts,
		&j.RunAt, &j.LockedAt, &j.LeaseVersion, &j.LastError, &j.CreatedAt, &j.UpdatedAt,
	)
	return j, err
}

func leaseWhereClause(paramIdx int, job Job) (string, any) {
	if job.LeaseVersion > 0 {
		return fmt.Sprintf(`"leaseVersion" = $%d`, paramIdx), job.LeaseVersion
	}
	return fmt.Sprintf(`"leaseVersion" = 0 AND ("lockedAt" IS NOT DISTINCT FROM $%d)`, paramIdx), job.LockedAt
}

// Enqueue inserts a new job or idempotently re-arms an existing "done"/"failed"
// job with the same Key inside a transaction. Existing "queued" or "running"
// jobs with the same Key are left untouched.
func (s *PostgresStore) Enqueue(ctx context.Context, opts EnqueueOptions) (Job, error) {
	if s.pool == nil {
		return Job{}, errors.New("pgqueue: postgres pool is nil")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Job{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	j, err := s.EnqueueTx(ctx, tx, opts)
	if err != nil {
		return Job{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Job{}, err
	}
	return j, nil
}

// EnqueueTx behaves like Enqueue using an arbitrary Execer (such as a pgx.Tx)
// for transactional outbox / atomic business-state + job insertion.
func (s *PostgresStore) EnqueueTx(ctx context.Context, q Execer, opts EnqueueOptions) (Job, error) {
	if q == nil {
		return Job{}, errors.New("pgqueue: execer is nil")
	}
	now := s.nowFunc().UTC()
	key, payload, runAt, maxAttempts, err := normalizeEnqueue(opts, now)
	if err != nil {
		return Job{}, err
	}
	jobType := strings.TrimSpace(opts.Type)
	id := newJobID()

	insertQuery := fmt.Sprintf(`
		INSERT INTO %s ("id", "key", "type", "status", "payload", "attempts", "maxAttempts", "runAt", "createdAt", "updatedAt")
		VALUES ($1, $2, $3, 'queued', $4::jsonb, 0, $5, $6, $7, $7)
		ON CONFLICT ("key") DO UPDATE SET
			"attempts" = 0,
			"lastError" = NULL,
			"lockedAt" = NULL,
			"maxAttempts" = EXCLUDED."maxAttempts",
			"payload" = EXCLUDED."payload",
			"runAt" = EXCLUDED."runAt",
			"status" = 'queued',
			"updatedAt" = $7
		WHERE %s."status" IN ('done', 'failed') AND %s."type" = EXCLUDED."type"
		RETURNING %s
	`, s.quoted, s.quoted, s.quoted, jobSelectCols)

	selectQuery := fmt.Sprintf(`
		SELECT %s
		FROM %s WHERE "key" = $1
		FOR UPDATE
	`, jobSelectCols, s.quoted)

	for attempt := 0; attempt < maxEnqueueConflictTries; attempt++ {
		j, err := scanJob(q.QueryRow(ctx, insertQuery, id, key, jobType, string(payload), maxAttempts, runAt, now))
		if err == nil {
			return j, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return Job{}, err
		}

		// Conflict with an existing active or mismatched-type row: inspect under lock.
		j, err = scanJob(q.QueryRow(ctx, selectQuery, key))
		if errors.Is(err, pgx.ErrNoRows) {
			// Concurrent purge removed the row between INSERT and SELECT; retry insert.
			continue
		}
		if err != nil {
			return Job{}, err
		}
		if j.Type != jobType {
			return Job{}, fmt.Errorf("%w: key %q has type %q, got %q", ErrJobTypeMismatch, key, j.Type, jobType)
		}
		if j.Status == StatusDone || j.Status == StatusFailed {
			// Row transitioned to terminal state between INSERT and SELECT; retry to re-arm.
			continue
		}
		return j, nil
	}
	return Job{}, errors.New("pgqueue: enqueue conflict retry limit exceeded")
}

// Claim atomically leases up to opts.Limit due jobs using FOR UPDATE SKIP LOCKED,
// expiring stale running jobs that exhausted MaxAttempts and reclaiming stale
// running jobs with remaining attempts. Returned jobs preserve runAt, id order.
func (s *PostgresStore) Claim(ctx context.Context, opts ClaimOptions) ([]Job, error) {
	if s.pool == nil {
		return nil, errors.New("pgqueue: postgres pool is nil")
	}
	limit := opts.Limit
	if limit <= 0 {
		limit = DefaultConcurrency
	}
	now := opts.Now
	if now.IsZero() {
		now = s.nowFunc()
	}
	now = now.UTC()
	stale := opts.StaleLockDuration
	if stale <= 0 {
		stale = DefaultStaleLockDuration
	}
	staleCutoff := now.Add(-stale)

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// First fail stale running jobs that have already exhausted MaxAttempts so
	// lease expiration cannot bypass retry caps or leave rows stranded running.
	if len(opts.Types) > 0 {
		expireSQL := fmt.Sprintf(`
			UPDATE %s
			SET "status" = 'failed', "lockedAt" = NULL, "lastError" = $1, "updatedAt" = $2
			WHERE "id" IN (
				SELECT "id" FROM %s
				WHERE "type" = ANY($3)
				  AND "status" = 'running'
				  AND "lockedAt" < $4
				  AND "attempts" >= "maxAttempts"
				FOR UPDATE SKIP LOCKED
			)
		`, s.quoted, s.quoted)
		if _, err := tx.Exec(ctx, expireSQL, staleLockExpiredError, now, opts.Types, staleCutoff); err != nil {
			return nil, err
		}
	} else {
		expireSQL := fmt.Sprintf(`
			UPDATE %s
			SET "status" = 'failed', "lockedAt" = NULL, "lastError" = $1, "updatedAt" = $2
			WHERE "id" IN (
				SELECT "id" FROM %s
				WHERE "status" = 'running'
				  AND "lockedAt" < $3
				  AND "attempts" >= "maxAttempts"
				FOR UPDATE SKIP LOCKED
			)
		`, s.quoted, s.quoted)
		if _, err := tx.Exec(ctx, expireSQL, staleLockExpiredError, now, staleCutoff); err != nil {
			return nil, err
		}
	}

	var rows pgx.Rows
	if len(opts.Types) > 0 {
		selectSQL := fmt.Sprintf(`
			SELECT "id" FROM %s
			WHERE "type" = ANY($1)
			  AND "runAt" <= $2
			  AND ("status" = 'queued' OR ("status" = 'running' AND "lockedAt" < $3 AND "attempts" < "maxAttempts"))
			ORDER BY "runAt" ASC, "id" ASC
			LIMIT $4
			FOR UPDATE SKIP LOCKED
		`, s.quoted)
		rows, err = tx.Query(ctx, selectSQL, opts.Types, now, staleCutoff, limit)
	} else {
		selectSQL := fmt.Sprintf(`
			SELECT "id" FROM %s
			WHERE "runAt" <= $1
			  AND ("status" = 'queued' OR ("status" = 'running' AND "lockedAt" < $2 AND "attempts" < "maxAttempts"))
			ORDER BY "runAt" ASC, "id" ASC
			LIMIT $3
			FOR UPDATE SKIP LOCKED
		`, s.quoted)
		rows, err = tx.Query(ctx, selectSQL, now, staleCutoff, limit)
	}
	if err != nil {
		return nil, err
	}

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		if err := tx.Commit(ctx); err != nil {
			return nil, err
		}
		return nil, nil
	}

	updateSQL := fmt.Sprintf(`
		UPDATE %s
		SET "attempts" = "attempts" + 1, "leaseVersion" = "leaseVersion" + 1, "lockedAt" = $1, "status" = 'running', "updatedAt" = $1
		WHERE "id" = ANY($2)
		RETURNING %s
	`, s.quoted, jobSelectCols)

	claimedRows, err := tx.Query(ctx, updateSQL, now, ids)
	if err != nil {
		return nil, err
	}
	defer claimedRows.Close()

	byID := make(map[string]Job, len(ids))
	for claimedRows.Next() {
		j, err := scanJob(claimedRows)
		if err != nil {
			return nil, err
		}
		byID[j.ID] = j
	}
	if err := claimedRows.Err(); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}

	out := make([]Job, 0, len(ids))
	for _, id := range ids {
		if j, ok := byID[id]; ok {
			out = append(out, j)
		}
	}
	return out, nil
}

// Renew extends the active lease timestamp of an owned running job without
// changing its LeaseVersion.
func (s *PostgresStore) Renew(ctx context.Context, job Job, now time.Time) (Job, error) {
	if s.pool == nil {
		return Job{}, errors.New("pgqueue: postgres pool is nil")
	}
	if now.IsZero() {
		now = s.nowFunc()
	}
	now = now.UTC()
	leaseClause, leaseArg := leaseWhereClause(3, job)
	query := fmt.Sprintf(`
		UPDATE %s SET "lockedAt" = $1, "updatedAt" = $1
		WHERE "id" = $2 AND "status" = 'running' AND %s
		RETURNING %s
	`, s.quoted, leaseClause, jobSelectCols)
	j, err := scanJob(s.pool.QueryRow(ctx, query, now, job.ID, leaseArg))
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrLeaseLost
	}
	return j, err
}

// Complete marks an owned running job as done (CAS-guarded by leaseVersion).
func (s *PostgresStore) Complete(ctx context.Context, job Job, now time.Time) error {
	if s.pool == nil {
		return errors.New("pgqueue: postgres pool is nil")
	}
	if now.IsZero() {
		now = s.nowFunc()
	}
	leaseClause, leaseArg := leaseWhereClause(3, job)
	query := fmt.Sprintf(`
		UPDATE %s SET "lockedAt" = NULL, "status" = 'done', "updatedAt" = $1
		WHERE "id" = $2 AND "status" = 'running' AND %s
	`, s.quoted, leaseClause)
	tag, err := s.pool.Exec(ctx, query, now.UTC(), job.ID, leaseArg)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

// Fail retries a job at nextRunAt while attempts < maxAttempts (unless forceDeadLetter),
// or moves it to dead-letter ("failed") when attempts are exhausted.
func (s *PostgresStore) Fail(ctx context.Context, job Job, errMsg string, now time.Time, nextRunAt time.Time, forceDeadLetter bool) (bool, error) {
	if s.pool == nil {
		return false, errors.New("pgqueue: postgres pool is nil")
	}
	if now.IsZero() {
		now = s.nowFunc()
	}
	now = now.UTC()
	deadLettered := forceDeadLetter || job.Attempts >= job.MaxAttempts
	nextStatus := StatusQueued
	runAt := nextRunAt.UTC()
	if deadLettered {
		nextStatus = StatusFailed
		runAt = job.RunAt.UTC()
	}
	leaseClause, leaseArg := leaseWhereClause(6, job)
	query := fmt.Sprintf(`
		UPDATE %s SET "lastError" = $1, "lockedAt" = NULL, "runAt" = $2, "status" = $3, "updatedAt" = $4
		WHERE "id" = $5 AND "status" = 'running' AND %s
	`, s.quoted, leaseClause)
	tag, err := s.pool.Exec(ctx, query, truncateError(errMsg), runAt, nextStatus, now, job.ID, leaseArg)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		return false, ErrLeaseLost
	}
	return deadLettered, nil
}

// Defer returns an owned running job to queued at until without consuming an attempt.
func (s *PostgresStore) Defer(ctx context.Context, job Job, until time.Time, now time.Time) error {
	if s.pool == nil {
		return errors.New("pgqueue: postgres pool is nil")
	}
	if now.IsZero() {
		now = s.nowFunc()
	}
	attempts := job.Attempts - 1
	if attempts < 0 {
		attempts = 0
	}
	leaseClause, leaseArg := leaseWhereClause(5, job)
	query := fmt.Sprintf(`
		UPDATE %s SET "attempts" = $1, "lockedAt" = NULL, "runAt" = $2, "status" = 'queued', "updatedAt" = $3
		WHERE "id" = $4 AND "status" = 'running' AND %s
	`, s.quoted, leaseClause)
	tag, err := s.pool.Exec(ctx, query, attempts, until.UTC(), now.UTC(), job.ID, leaseArg)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

// Reschedule resets attempts to 0, updates payload and runAt, and re-queues an owned running job.
func (s *PostgresStore) Reschedule(ctx context.Context, job Job, until time.Time, payload any, now time.Time) error {
	if s.pool == nil {
		return errors.New("pgqueue: postgres pool is nil")
	}
	if now.IsZero() {
		now = s.nowFunc()
	}
	encoded, err := encodePayload(payload)
	if err != nil {
		return err
	}
	leaseClause, leaseArg := leaseWhereClause(5, job)
	query := fmt.Sprintf(`
		UPDATE %s SET "attempts" = 0, "lockedAt" = NULL, "payload" = $1::jsonb, "runAt" = $2, "status" = 'queued', "updatedAt" = $3
		WHERE "id" = $4 AND "status" = 'running' AND %s
	`, s.quoted, leaseClause)
	tag, err := s.pool.Exec(ctx, query, string(encoded), until.UTC(), now.UTC(), job.ID, leaseArg)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

// ListDeadLetter returns failed (dead-lettered) jobs ordered most recently updated first.
func (s *PostgresStore) ListDeadLetter(ctx context.Context, limit int) ([]Job, error) {
	if s.pool == nil {
		return nil, errors.New("pgqueue: postgres pool is nil")
	}
	if limit <= 0 {
		limit = 50
	}
	query := fmt.Sprintf(`
		SELECT %s
		FROM %s WHERE "status" = 'failed'
		ORDER BY "updatedAt" DESC
		LIMIT $1
	`, jobSelectCols, s.quoted)
	rows, err := s.pool.Query(ctx, query, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Job, 0)
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

// ReplayDeadLetter moves a dead-lettered ("failed") job back to "queued" with attempts reset to 0.
func (s *PostgresStore) ReplayDeadLetter(ctx context.Context, jobID string, runAt time.Time, now time.Time) error {
	if s.pool == nil {
		return errors.New("pgqueue: postgres pool is nil")
	}
	if now.IsZero() {
		now = s.nowFunc()
	}
	if runAt.IsZero() {
		runAt = now
	}
	query := fmt.Sprintf(`
		UPDATE %s
		SET "status" = 'queued', "attempts" = 0, "lastError" = NULL, "lockedAt" = NULL, "runAt" = $1, "updatedAt" = $2
		WHERE "id" = $3 AND "status" = 'failed'
	`, s.quoted)
	tag, err := s.pool.Exec(ctx, query, runAt.UTC(), now.UTC(), jobID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrJobNotFound
	}
	return nil
}

// PurgeCompleted deletes completed ("done") jobs whose updatedAt is older than olderThan.
func (s *PostgresStore) PurgeCompleted(ctx context.Context, olderThan time.Time) (int64, error) {
	if s.pool == nil {
		return 0, errors.New("pgqueue: postgres pool is nil")
	}
	query := fmt.Sprintf(`DELETE FROM %s WHERE "status" = 'done' AND "updatedAt" < $1`, s.quoted)
	tag, err := s.pool.Exec(ctx, query, olderThan.UTC())
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// Counts returns grouped job counts by type and status.
func (s *PostgresStore) Counts(ctx context.Context) ([]CountRow, error) {
	if s.pool == nil {
		return nil, errors.New("pgqueue: postgres pool is nil")
	}
	query := fmt.Sprintf(`
		SELECT "type", "status", count(*)::int
		FROM %s
		GROUP BY "type", "status"
		ORDER BY "type", "status"
	`, s.quoted)
	rows, err := s.pool.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]CountRow, 0)
	for rows.Next() {
		var r CountRow
		if err := rows.Scan(&r.Type, &r.Status, &r.Count); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

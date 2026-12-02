package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/konlanbuilds/Gofari/jobs"
	"github.com/konlanbuilds/Gofari/queue"
)

type Store struct{ Pool *pgxpool.Pool }

func New(pool *pgxpool.Pool) *Store { return &Store{Pool: pool} }

func (s *Store) Ping(ctx context.Context) error { return s.Pool.Ping(ctx) }

func (s *Store) Enqueue(ctx context.Context, job jobs.Job) (jobs.Job, error) {
	if job.Payload == nil {
		job.Payload = json.RawMessage("null")
	}
	if job.PayloadVersion == 0 {
		job.PayloadVersion = 1
	}
	if job.MaxAttempts == 0 {
		job.MaxAttempts = 5
	}
	var result jobs.Job
	transaction, err := s.Pool.Begin(ctx)
	if err != nil {
		return jobs.Job{}, err
	}
	defer transaction.Rollback(ctx)

	err = scanJob(transaction.QueryRow(ctx, `
		INSERT INTO jobs (
			target_kind, target_name, payload, payload_version, idempotency_key,
			max_attempts, run_at, trace_parent
		) VALUES ($1, $2, $3::jsonb, $4, $5, $6, COALESCE($7, now()), $8)
		ON CONFLICT (target_kind, target_name, idempotency_key)
			WHERE idempotency_key IS NOT NULL DO NOTHING
		RETURNING `+jobColumns, job.TargetKind, job.TargetName, []byte(job.Payload),
		job.PayloadVersion, nullableString(job.IdempotencyKey), job.MaxAttempts,
		nullableTime(job.RunAt), nullableString(job.TraceParent)), &result)
	if err == nil {
		return result, transaction.Commit(ctx)
	}
	if !errors.Is(err, pgx.ErrNoRows) || job.IdempotencyKey == "" {
		return jobs.Job{}, err
	}

	err = scanJob(transaction.QueryRow(ctx, `SELECT `+jobColumns+`
		FROM jobs WHERE target_kind=$1 AND target_name=$2 AND idempotency_key=$3`,
		job.TargetKind, job.TargetName, job.IdempotencyKey), &result)
	if err != nil {
		return jobs.Job{}, err
	}
	if !sameJSON(result.Payload, job.Payload) || result.PayloadVersion != job.PayloadVersion {
		return jobs.Job{}, queue.ErrConflict
	}
	return result, transaction.Commit(ctx)
}

func (s *Store) Get(ctx context.Context, id uuid.UUID) (jobs.Job, error) {
	var job jobs.Job
	err := scanJob(s.Pool.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id=$1`, id), &job)
	if errors.Is(err, pgx.ErrNoRows) {
		return jobs.Job{}, queue.ErrNotFound
	}
	return job, err
}

func (s *Store) List(ctx context.Context, status jobs.Status, limit int) ([]jobs.Job, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.Pool.Query(ctx, `SELECT `+jobColumns+` FROM jobs
		WHERE ($1 = '' OR status = $1) ORDER BY created_at DESC, id DESC LIMIT $2`, status, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []jobs.Job
	for rows.Next() {
		var job jobs.Job
		if err := rows.Scan(jobScanArgs(&job)...); err != nil {
			return nil, err
		}
		result = append(result, job)
	}
	return result, rows.Err()
}

func (s *Store) Claim(ctx context.Context, workerID string, lease time.Duration) (*jobs.Job, error) {
	var job jobs.Job
	err := scanJob(s.Pool.QueryRow(ctx, `
		WITH candidate AS (
			SELECT id
			FROM jobs
			WHERE status = 'queued'
			  AND run_at <= now()
			  AND attempts < max_attempts
			ORDER BY run_at, created_at, id
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs j
		SET status = 'running',
		    attempts = j.attempts + 1,
		    started_at = COALESCE(j.started_at, now()),
		    lease_until = now() + make_interval(secs => $2),
		    lease_token = gen_random_uuid(),
		    worker_id = $1,
		    updated_at = now()
		FROM candidate c
		WHERE j.id = c.id
		RETURNING `+jobColumnsJ, workerID, lease.Seconds()), &job)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &job, nil
}

func (s *Store) Heartbeat(ctx context.Context, id, leaseToken uuid.UUID, lease time.Duration) (bool, error) {
	var cancelRequestedAt *time.Time
	err := s.Pool.QueryRow(ctx, `
		UPDATE jobs
		SET lease_until = now() + make_interval(secs => $3),
		    updated_at = now()
		WHERE id = $1
		  AND lease_token = $2
		  AND status = 'running'
		  AND lease_until >= now()
		RETURNING cancel_requested_at`, id, leaseToken, lease.Seconds()).Scan(&cancelRequestedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, s.leaseMissError(ctx, id)
	}
	if err != nil {
		return false, err
	}
	return cancelRequestedAt != nil, nil
}

func (s *Store) AcknowledgeSuccess(ctx context.Context, id, leaseToken uuid.UUID, result []byte) error {
	tag, err := s.Pool.Exec(ctx, `
		UPDATE jobs
		SET status = CASE WHEN cancel_requested_at IS NOT NULL
		                  THEN 'cancelled' ELSE 'succeeded' END,
		    result = CASE WHEN cancel_requested_at IS NULL
		                  THEN $3::jsonb ELSE NULL END,
		    finished_at = now(),
		    lease_until = NULL,
		    lease_token = NULL,
		    worker_id = NULL,
		    updated_at = now()
		WHERE id = $1
		  AND lease_token = $2
		  AND status = 'running'
		  AND lease_until >= now()`, id, leaseToken, nullableJSON(result))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return s.leaseMissError(ctx, id)
	}
	return nil
}

func (s *Store) AcknowledgeFailure(ctx context.Context, id, leaseToken uuid.UUID, lastErr string, retryDelay *time.Duration) error {
	if len(lastErr) > 4096 {
		lastErr = truncateUTF8(lastErr, 4096)
	}
	permanent := retryDelay == nil
	var retrySeconds float64
	if retryDelay != nil {
		retrySeconds = retryDelay.Seconds()
	}
	tag, err := s.Pool.Exec(ctx, `
		UPDATE jobs
		SET status = CASE
		        WHEN cancel_requested_at IS NOT NULL THEN 'cancelled'
		        WHEN $3::boolean OR attempts >= max_attempts THEN 'failed'
		        ELSE 'queued'
		    END,
		    last_error = CASE WHEN cancel_requested_at IS NOT NULL
		                      THEN NULL ELSE $4 END,
		    finished_at = CASE
		        WHEN cancel_requested_at IS NOT NULL
		          OR $3::boolean
		          OR attempts >= max_attempts THEN now()
		        ELSE NULL
		    END,
		    run_at = CASE
		        WHEN cancel_requested_at IS NULL
		          AND NOT $3::boolean
		          AND attempts < max_attempts
		        THEN now() + make_interval(secs => $5)
		        ELSE run_at
		    END,
		    lease_until = NULL,
		    lease_token = NULL,
		    worker_id = NULL,
		    updated_at = now()
		WHERE id = $1
		  AND lease_token = $2
		  AND status = 'running'
		  AND lease_until >= now()`, id, leaseToken, permanent, lastErr, retrySeconds)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return s.leaseMissError(ctx, id)
	}
	return nil
}

func (s *Store) CancelRequested(ctx context.Context, id uuid.UUID) error {
	tag, err := s.Pool.Exec(ctx, `
		UPDATE jobs
		SET status = CASE WHEN status = 'queued' THEN 'cancelled' ELSE status END,
		    cancel_requested_at = CASE
		        WHEN status = 'cancelled' THEN cancel_requested_at
		        ELSE COALESCE(cancel_requested_at, now())
		    END,
		    finished_at = CASE WHEN status = 'queued' THEN now() ELSE finished_at END,
		    updated_at = CASE WHEN status = 'cancelled' THEN updated_at ELSE now() END
		WHERE id = $1
		  AND status IN ('queued', 'running', 'cancelled')`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 0 {
		return nil
	}
	var status jobs.Status
	err = s.Pool.QueryRow(ctx, `SELECT status FROM jobs WHERE id = $1`, id).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return queue.ErrNotFound
	}
	if err != nil {
		return err
	}
	return queue.ErrInvalidState
}

func (s *Store) RecoverExpired(ctx context.Context, limit int) ([]jobs.Job, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.Pool.Query(ctx, `
		WITH expired AS (
			SELECT id
			FROM jobs
			WHERE status = 'running'
			  AND lease_until < now()
			ORDER BY lease_until
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs j
		SET status = CASE
		        WHEN j.cancel_requested_at IS NOT NULL THEN 'cancelled'
		        WHEN j.attempts >= j.max_attempts THEN 'failed'
		        ELSE 'queued'
		    END,
		    last_error = CASE
		        WHEN j.cancel_requested_at IS NULL
		          AND j.attempts >= j.max_attempts
		        THEN 'lease expired after final attempt'
		        ELSE j.last_error
		    END,
		    finished_at = CASE
		        WHEN j.cancel_requested_at IS NOT NULL
		          OR j.attempts >= j.max_attempts THEN now()
		        ELSE NULL
		    END,
		    lease_until = NULL,
		    lease_token = NULL,
		    worker_id = NULL,
		    updated_at = now()
		FROM expired e
		WHERE j.id = e.id
		RETURNING `+jobColumnsJ, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var recovered []jobs.Job
	for rows.Next() {
		var job jobs.Job
		if err := rows.Scan(jobScanArgs(&job)...); err != nil {
			return nil, err
		}
		recovered = append(recovered, job)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return recovered, nil
}

func (s *Store) Retry(ctx context.Context, id uuid.UUID) error {
	tag, err := s.Pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'queued',
		    attempts = 0,
		    run_at = now(),
		    finished_at = NULL,
		    last_error = NULL,
		    result = NULL,
		    lease_until = NULL,
		    lease_token = NULL,
		    worker_id = NULL,
		    cancel_requested_at = NULL,
		    updated_at = now()
		WHERE id = $1 AND status = 'failed'`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 0 {
		return nil
	}
	var exists bool
	err = s.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM jobs WHERE id = $1)`, id).Scan(&exists)
	if err != nil {
		return err
	}
	if !exists {
		return queue.ErrNotFound
	}
	return queue.ErrInvalidState
}

func (s *Store) leaseMissError(ctx context.Context, id uuid.UUID) error {
	var exists bool
	err := s.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM jobs WHERE id = $1)`, id).Scan(&exists)
	if err != nil {
		return err
	}
	if !exists {
		return queue.ErrNotFound
	}
	return queue.ErrLeaseLost
}

func nullableJSON(value []byte) any {
	if value == nil {
		return nil
	}
	return value
}

func truncateUTF8(value string, maxBytes int) string {
	if len(value) <= maxBytes {
		return value
	}
	value = value[:maxBytes]
	for len(value) > 0 && !utf8.ValidString(value) {
		value = value[:len(value)-1]
	}
	return value
}

const jobColumns = `id, target_kind, target_name, payload, payload_version, status,
	COALESCE(idempotency_key, ''), attempts, max_attempts, run_at, lease_until,
	COALESCE(lease_token, '00000000-0000-0000-0000-000000000000'::uuid),
	COALESCE(worker_id, ''), COALESCE(last_error, ''), result, cancel_requested_at,
	COALESCE(trace_parent, ''), created_at, started_at, finished_at, updated_at`

const jobColumnsJ = `j.id, j.target_kind, j.target_name, j.payload, j.payload_version, j.status,
	COALESCE(j.idempotency_key, ''), j.attempts, j.max_attempts, j.run_at, j.lease_until,
	COALESCE(j.lease_token, '00000000-0000-0000-0000-000000000000'::uuid),
	COALESCE(j.worker_id, ''), COALESCE(j.last_error, ''), j.result, j.cancel_requested_at,
	COALESCE(j.trace_parent, ''), j.created_at, j.started_at, j.finished_at, j.updated_at`

func scanJob(row pgx.Row, job *jobs.Job) error { return row.Scan(jobScanArgs(job)...) }

func jobScanArgs(job *jobs.Job) []any {
	return []any{
		&job.ID, &job.TargetKind, &job.TargetName, &job.Payload, &job.PayloadVersion,
		&job.Status, &job.IdempotencyKey, &job.Attempts, &job.MaxAttempts, &job.RunAt,
		&job.LeaseUntil, &job.LeaseToken, &job.WorkerID, &job.LastError, &job.Result,
		&job.CancelRequestedAt, &job.TraceParent, &job.CreatedAt, &job.StartedAt,
		&job.FinishedAt, &job.UpdatedAt,
	}
}

func nullableString(value string) any {
	if value == "" {
		return nil
	}
	return value
}

func nullableTime(value time.Time) any {
	if value.IsZero() {
		return nil
	}
	return value
}

func sameJSON(left, right []byte) bool {
	var a, b any
	if json.Unmarshal(left, &a) != nil || json.Unmarshal(right, &b) != nil {
		return string(left) == string(right)
	}
	return reflect.DeepEqual(a, b)
}

var _ queue.Store = (*Store)(nil)

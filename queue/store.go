package queue

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/konlanbuilds/Gofari/jobs"
)

var ErrConflict = errors.New("job conflicts with existing idempotency key")
var ErrLeaseLost = errors.New("job lease lost")
var ErrNotFound = errors.New("job not found")
var ErrInvalidState = errors.New("job is in an invalid state")

type Store interface {
	Enqueue(ctx context.Context, job jobs.Job) (jobs.Job, error)
	Get(ctx context.Context, id uuid.UUID) (jobs.Job, error)
	List(ctx context.Context, status jobs.Status, limit int) ([]jobs.Job, error)
	Claim(ctx context.Context, workerID string, lease time.Duration) (*jobs.Job, error)
	Heartbeat(ctx context.Context, id uuid.UUID, leaseToken uuid.UUID, lease time.Duration) (cancelRequested bool, err error)
	AcknowledgeSuccess(ctx context.Context, id uuid.UUID, leaseToken uuid.UUID, result []byte) error
	// A nil retryDelay marks the failure permanent; otherwise the store schedules using its clock.
	AcknowledgeFailure(ctx context.Context, id uuid.UUID, leaseToken uuid.UUID, lastErr string, retryDelay *time.Duration) error
	CancelRequested(ctx context.Context, id uuid.UUID) error
	RecoverExpired(ctx context.Context, limit int) ([]jobs.Job, error)
	Retry(ctx context.Context, id uuid.UUID) error
}

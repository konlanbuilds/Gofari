package memory

import (
	"context"
	"encoding/json"
	"sort"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/konlanbuilds/Gofari/jobs"
	"github.com/konlanbuilds/Gofari/queue"
)

type Store struct {
	mu   sync.Mutex
	jobs map[uuid.UUID]jobs.Job
}

func New() *Store {
	return &Store{
		jobs: make(map[uuid.UUID]jobs.Job),
	}
}

func (s *Store) Get(ctx context.Context, id uuid.UUID) (jobs.Job, error) {
	if err := ctx.Err(); err != nil {
		return jobs.Job{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.jobs[id]
	if !ok {
		return jobs.Job{}, queue.ErrNotFound
	}
	return job, nil
}

func (s *Store) List(ctx context.Context, status jobs.Status, limit int) ([]jobs.Job, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit <= 0 {
		limit = 100
	}
	result := make([]jobs.Job, 0, limit)
	for _, job := range s.jobs {
		if status != "" && job.Status != status {
			continue
		}
		result = append(result, job)
		if len(result) == limit {
			break
		}
	}
	return result, nil
}

func (s *Store) Enqueue(ctx context.Context, job jobs.Job) (jobs.Job, error) {
	if ctx.Err() != nil {
		return jobs.Job{}, ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if job.ID == uuid.Nil {
		job.ID = uuid.New()
	}
	if job.PayloadVersion == 0 {
		job.PayloadVersion = 1
	}
	if job.MaxAttempts == 0 {
		job.MaxAttempts = 5
	}
	if job.MaxAttempts < 1 {
		job.MaxAttempts = 1
	}
	if job.MaxAttempts > 100 {
		job.MaxAttempts = 100
	}
	now := time.Now().UTC()
	if job.RunAt.IsZero() {
		job.RunAt = now
	}
	if job.CreatedAt.IsZero() {
		job.CreatedAt = now
	}
	if job.UpdatedAt.IsZero() {
		job.UpdatedAt = now
	}
	job.Status = jobs.StatusQueued
	job.Attempts = 0
	job.LeaseUntil = nil
	job.LeaseToken = uuid.Nil
	job.WorkerID = ""
	job.LastError = ""
	job.Result = nil
	job.FinishedAt = nil
	job.StartedAt = nil
	job.CancelRequestedAt = nil

	s.jobs[job.ID] = job
	return job, nil
}

func (s *Store) Claim(ctx context.Context, workerID string, lease time.Duration) (*jobs.Job, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().UTC()
	var chosenID uuid.UUID
	var chosenJob jobs.Job
	found := false

	for id, j := range s.jobs {
		if j.Status != jobs.StatusQueued {
			continue
		}
		if j.CancelRequestedAt != nil {
			continue
		}
		if j.Attempts >= j.MaxAttempts {
			continue
		}
		if j.RunAt.After(now) {
			continue
		}
		if !found {
			chosenID = id
			chosenJob = j
			found = true
			continue
		}

		if j.RunAt.Before(chosenJob.RunAt) ||
			(j.RunAt.Equal(chosenJob.RunAt) && j.CreatedAt.Before(chosenJob.CreatedAt)) ||
			(j.RunAt.Equal(chosenJob.RunAt) && j.CreatedAt.Equal(chosenJob.CreatedAt) && id.String() < chosenID.String()) {
			chosenID = id
			chosenJob = j
		}
	}
	if !found {
		return nil, nil
	}

	claimedJob := s.jobs[chosenID]
	if claimedJob.Status != jobs.StatusQueued {
		return nil, nil
	}
	claimedJob.Attempts++
	if claimedJob.StartedAt == nil {
		sn := time.Now().UTC()
		claimedJob.StartedAt = &sn
	}
	leaseUntil := time.Now().UTC().Add(lease)
	claimedJob.LeaseUntil = &leaseUntil
	claimedJob.LeaseToken = uuid.New()
	claimedJob.WorkerID = workerID
	claimedJob.Status = jobs.StatusRunning
	claimedJob.UpdatedAt = time.Now().UTC()
	s.jobs[claimedJob.ID] = claimedJob
	return &claimedJob, nil
}

func (s *Store) Heartbeat(ctx context.Context, id uuid.UUID, leaseToken uuid.UUID, lease time.Duration) (bool, error) {
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	j, ok := s.jobs[id]
	if !ok {
		return false, queue.ErrNotFound
	}
	now := time.Now().UTC()
	if j.Status != jobs.StatusRunning ||
		j.LeaseToken != leaseToken ||
		j.LeaseUntil == nil ||
		!j.LeaseUntil.After(now) {
		return false, queue.ErrLeaseLost
	}

	leaseUntil := now.Add(lease)
	j.LeaseUntil = &leaseUntil
	j.UpdatedAt = now
	s.jobs[id] = j
	return j.CancelRequestedAt != nil, nil
}

func (s *Store) AcknowledgeSuccess(ctx context.Context, id uuid.UUID, leaseToken uuid.UUID, result []byte) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return queue.ErrNotFound
	}
	now := time.Now().UTC()
	if j.Status != jobs.StatusRunning ||
		j.LeaseToken != leaseToken ||
		j.LeaseUntil == nil ||
		!j.LeaseUntil.After(now) {
		return queue.ErrLeaseLost
	}
	if j.CancelRequestedAt != nil {
		j.Status = jobs.StatusCancelled
		j.Result = nil
	} else {
		j.Status = jobs.StatusSucceeded
		j.Result = nil
		if result != nil {
			j.Result = append(json.RawMessage(nil), result...)
		}
	}
	j.FinishedAt = &now
	j.LeaseUntil = nil
	j.LeaseToken = uuid.Nil
	j.WorkerID = ""
	j.UpdatedAt = now
	s.jobs[id] = j
	return nil
}

func (s *Store) AcknowledgeFailure(ctx context.Context, id uuid.UUID, leaseToken uuid.UUID, lastErr string, retryDelay *time.Duration) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return queue.ErrNotFound
	}
	now := time.Now().UTC()
	if j.Status != jobs.StatusRunning ||
		j.LeaseToken != leaseToken ||
		j.LeaseUntil == nil ||
		!j.LeaseUntil.After(now) {
		return queue.ErrLeaseLost
	}
	if len(lastErr) > 4096 {
		lastErr = lastErr[:4096]
		for len(lastErr) > 0 && !utf8.ValidString(lastErr) {
			lastErr = lastErr[:len(lastErr)-1]
		}
	}

	if j.CancelRequestedAt != nil {
		j.Status = jobs.StatusCancelled
		j.LastError = ""
		j.FinishedAt = &now
		j.LeaseUntil = nil
		j.LeaseToken = uuid.Nil
		j.WorkerID = ""
		j.UpdatedAt = now
		s.jobs[id] = j
		return nil
	}

	permanent := retryDelay == nil
	if !permanent && j.Attempts < j.MaxAttempts {
		j.LastError = lastErr
		j.Status = jobs.StatusQueued
		j.RunAt = now.Add(*retryDelay)
		j.FinishedAt = nil
		j.LeaseUntil = nil
		j.LeaseToken = uuid.Nil
		j.WorkerID = ""
		j.UpdatedAt = now
		s.jobs[id] = j
		return nil
	}
	j.Status = jobs.StatusFailed
	j.LastError = lastErr
	j.FinishedAt = &now
	j.LeaseUntil = nil
	j.LeaseToken = uuid.Nil
	j.WorkerID = ""
	j.UpdatedAt = now
	s.jobs[id] = j
	return nil
}

func (s *Store) CancelRequested(ctx context.Context, id uuid.UUID) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return queue.ErrNotFound
	}
	now := time.Now().UTC()
	if j.Status == jobs.StatusQueued {
		j.Status = jobs.StatusCancelled
		j.CancelRequestedAt = &now
		j.FinishedAt = &now
		j.LeaseUntil = nil
		j.LeaseToken = uuid.Nil
		j.WorkerID = ""
		j.UpdatedAt = now
		s.jobs[id] = j
		return nil
	}
	if j.Status == jobs.StatusRunning {
		if j.CancelRequestedAt == nil {
			j.CancelRequestedAt = &now
			j.UpdatedAt = now
			s.jobs[id] = j
		}
		return nil
	}
	if j.Status == jobs.StatusCancelled {
		return nil
	}
	return queue.ErrInvalidState
}

func (s *Store) RecoverExpired(ctx context.Context, limit int) ([]jobs.Job, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if limit <= 0 {
		limit = 100
	}
	now := time.Now().UTC()
	type expiredJob struct {
		id  uuid.UUID
		job jobs.Job
	}
	expired := make([]expiredJob, 0)
	for id, j := range s.jobs {
		if j.Status == jobs.StatusRunning &&
			j.LeaseUntil != nil &&
			j.LeaseUntil.Before(now) {
			expired = append(expired, expiredJob{id: id, job: j})
		}
	}

	// Match the SQL reaper's deterministic lease-time ordering.
	sort.Slice(expired, func(i, k int) bool {
		left := expired[i].job.LeaseUntil
		right := expired[k].job.LeaseUntil
		if left.Equal(*right) {
			return expired[i].id.String() < expired[k].id.String()
		}
		return left.Before(*right)
	})
	if len(expired) > limit {
		expired = expired[:limit]
	}

	recovered := make([]jobs.Job, 0, len(expired))
	for _, item := range expired {
		j := item.job
		if j.CancelRequestedAt != nil {
			j.Status = jobs.StatusCancelled
			j.FinishedAt = &now
		} else if j.Attempts >= j.MaxAttempts {
			j.Status = jobs.StatusFailed
			j.LastError = "lease expired after final attempt"
			j.FinishedAt = &now
		} else {
			j.Status = jobs.StatusQueued
			j.FinishedAt = nil
		}
		j.LeaseUntil = nil
		j.LeaseToken = uuid.Nil
		j.WorkerID = ""
		j.UpdatedAt = now
		s.jobs[item.id] = j
		recovered = append(recovered, j)
	}
	return recovered, nil
}

func (s *Store) Retry(ctx context.Context, id uuid.UUID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	j, ok := s.jobs[id]
	if !ok {
		return queue.ErrNotFound
	}
	if j.Status != jobs.StatusFailed {
		return queue.ErrInvalidState
	}

	now := time.Now().UTC()
	j.Status = jobs.StatusQueued
	j.Attempts = 0
	j.RunAt = now
	j.FinishedAt = nil
	j.LastError = ""
	j.Result = nil
	j.LeaseUntil = nil
	j.LeaseToken = uuid.Nil
	j.WorkerID = ""
	j.CancelRequestedAt = nil
	j.UpdatedAt = now
	s.jobs[id] = j
	return nil
}

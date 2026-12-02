package memory

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/konlanbuilds/Gofari/jobs"
	"github.com/konlanbuilds/Gofari/queue"
)

func TestStoreLifecycle(t *testing.T) {
	store := New()
	enqueued, err := store.Enqueue(context.Background(), jobs.Job{
		TargetKind: jobs.TargetTask, TargetName: "task", MaxAttempts: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := store.Claim(context.Background(), "worker", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if claimed == nil || claimed.ID != enqueued.ID || claimed.Status != jobs.StatusRunning {
		t.Fatalf("unexpected claim: %+v", claimed)
	}
	if err := store.AcknowledgeSuccess(context.Background(), claimed.ID, claimed.LeaseToken, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	if err := store.AcknowledgeSuccess(context.Background(), claimed.ID, claimed.LeaseToken, nil); err == nil {
		t.Fatal("expected second acknowledgement to fail")
	}
}

func TestStoreRejectsStaleLeaseToken(t *testing.T) {
	store := New()
	job, err := store.Enqueue(context.Background(), jobs.Job{TargetKind: jobs.TargetTask, MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := store.Claim(context.Background(), "worker", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.AcknowledgeSuccess(context.Background(), job.ID, job.LeaseToken, nil); err == nil {
		t.Fatal("expected stale token to fail")
	}
	if err := store.AcknowledgeSuccess(context.Background(), claimed.ID, claimed.LeaseToken, nil); err != nil {
		t.Fatal(err)
	}
}

func TestCancelQueuedJob(t *testing.T) {
	store := New()
	job, err := store.Enqueue(context.Background(), jobs.Job{TargetKind: jobs.TargetTask})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.CancelRequested(context.Background(), job.ID); err != nil {
		t.Fatal(err)
	}
	if claimed, err := store.Claim(context.Background(), "worker", time.Second); err != nil || claimed != nil {
		t.Fatalf("cancelled job was claimable: job=%v err=%v", claimed, err)
	}
}

func TestHeartbeatAndLeaseLost(t *testing.T) {
	store := New()
	job, err := store.Enqueue(context.Background(), jobs.Job{TargetKind: jobs.TargetTask})
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := store.Claim(context.Background(), "worker", time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	cancelled, err := store.Heartbeat(context.Background(), job.ID, claimed.LeaseToken, time.Minute)
	if err != nil || cancelled {
		t.Fatalf("unexpected heartbeat: cancelled=%v err=%v", cancelled, err)
	}
	if err := store.CancelRequested(context.Background(), job.ID); err != nil {
		t.Fatal(err)
	}
	cancelled, err = store.Heartbeat(context.Background(), job.ID, claimed.LeaseToken, time.Minute)
	if err != nil || !cancelled {
		t.Fatalf("heartbeat did not report cancellation: cancelled=%v err=%v", cancelled, err)
	}
	if err := store.AcknowledgeSuccess(context.Background(), job.ID, claimed.LeaseToken, []byte(`"ok"`)); err != nil {
		t.Fatal(err)
	}
	got, err := store.Get(context.Background(), job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != jobs.StatusCancelled || got.Result != nil {
		t.Fatalf("cancellation did not win: %+v", got)
	}
	if _, err := store.Heartbeat(context.Background(), job.ID, claimed.LeaseToken, time.Minute); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("expected lease lost, got %v", err)
	}
}

func TestFailureRetryAndCancellation(t *testing.T) {
	store := New()
	job, err := store.Enqueue(context.Background(), jobs.Job{TargetKind: jobs.TargetTask, MaxAttempts: 2})
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := store.Claim(context.Background(), "worker", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	retryAt := time.Now().UTC().Add(-time.Second)
	if err := store.AcknowledgeFailure(context.Background(), job.ID, claimed.LeaseToken, "retry me", &retryAt); err != nil {
		t.Fatal(err)
	}
	got, err := store.Get(context.Background(), job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != jobs.StatusQueued || got.LastError != "retry me" || got.LeaseToken != uuid.Nil {
		t.Fatalf("unexpected retry state: %+v", got)
	}

	claimed, err = store.Claim(context.Background(), "worker-2", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.CancelRequested(context.Background(), job.ID); err != nil {
		t.Fatal(err)
	}
	if err := store.AcknowledgeFailure(context.Background(), job.ID, claimed.LeaseToken, "should lose", nil); err != nil {
		t.Fatal(err)
	}
	got, err = store.Get(context.Background(), job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != jobs.StatusCancelled || got.LastError != "" {
		t.Fatalf("cancellation did not win failure: %+v", got)
	}
}

func TestRecoverExpiredAndRetryReset(t *testing.T) {
	store := New()
	retryJob, err := store.Enqueue(context.Background(), jobs.Job{TargetKind: jobs.TargetTask, MaxAttempts: 2})
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := store.Claim(context.Background(), "worker", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	store.mu.Lock()
	j := store.jobs[retryJob.ID]
	past := time.Now().UTC().Add(-time.Minute)
	j.LeaseUntil = &past
	store.jobs[retryJob.ID] = j
	store.mu.Unlock()

	recovered, err := store.RecoverExpired(context.Background(), 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(recovered) != 1 || recovered[0].Status != jobs.StatusQueued {
		t.Fatalf("unexpected recovery: %+v", recovered)
	}
	recoveredJob, err := store.Get(context.Background(), retryJob.ID)
	if err != nil {
		t.Fatal(err)
	}
	if recoveredJob.LeaseUntil != nil || recoveredJob.LeaseToken != uuid.Nil || recoveredJob.WorkerID != "" {
		t.Fatalf("lease fields were not cleaned: %+v", recoveredJob)
	}

	if err := store.CancelRequested(context.Background(), retryJob.ID); err != nil {
		t.Fatal(err)
	}
	if err := store.CancelRequested(context.Background(), retryJob.ID); err != nil {
		t.Fatal(err)
	}
	if err := store.Retry(context.Background(), retryJob.ID); !errors.Is(err, queue.ErrInvalidState) {
		t.Fatalf("cancelled job should not retry: %v", err)
	}

	failedJob, err := store.Enqueue(context.Background(), jobs.Job{TargetKind: jobs.TargetTask, MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	claimed, err = store.Claim(context.Background(), "worker", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.AcknowledgeFailure(context.Background(), failedJob.ID, claimed.LeaseToken, "permanent", nil); err != nil {
		t.Fatal(err)
	}
	if err := store.Retry(context.Background(), failedJob.ID); err != nil {
		t.Fatal(err)
	}
	got, err := store.Get(context.Background(), failedJob.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != jobs.StatusQueued || got.Attempts != 0 || got.FinishedAt != nil ||
		got.LastError != "" || got.Result != nil || got.CancelRequestedAt != nil ||
		got.LeaseUntil != nil || got.LeaseToken != uuid.Nil || got.WorkerID != "" {
		t.Fatalf("manual retry did not reset job: %+v", got)
	}
	if err := store.Retry(context.Background(), failedJob.ID); !errors.Is(err, queue.ErrInvalidState) {
		t.Fatalf("second retry should fail invalid state: %v", err)
	}
}

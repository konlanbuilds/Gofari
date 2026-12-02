package worker

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/konlanbuilds/Gofari/executor"
	"github.com/konlanbuilds/Gofari/jobs"
	"github.com/konlanbuilds/Gofari/queue"
	"github.com/konlanbuilds/Gofari/queue/memory"
)

func TestProcessOneExecutesRegisteredTask(t *testing.T) {
	store := newHeartbeatMemoryStore()
	reg := executor.NewRegistry()
	if err := reg.Register("success", &executor.TestSuccess{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Enqueue(context.Background(), jobs.Job{
		TargetKind: jobs.TargetTask, TargetName: "success", MaxAttempts: 1,
	}); err != nil {
		t.Fatal(err)
	}
	w := New(store, reg, "worker", time.Second)
	processed, err := w.ProcessOne(context.Background())
	if err != nil || !processed {
		t.Fatalf("ProcessOne() = %v, %v", processed, err)
	}
}

func TestRunStopsOnContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w := New(newHeartbeatMemoryStore(), executor.NewRegistry(), "worker", time.Second)
	if err := w.Run(ctx, time.Millisecond); err != nil {
		t.Fatal(err)
	}
}

func TestProcessOneCancelsExecutorWhenHeartbeatRequestsCancellation(t *testing.T) {
	store, started, canceled, heartbeatCalled := setupHeartbeatTest(t, func(context.Context, uuid.UUID, uuid.UUID, time.Duration) (bool, error) {
		return true, nil
	})
	w := New(store, registryWithExecutor(t, &waitForCancellationExecutor{started: started, canceled: canceled}), "worker", time.Second)
	w.HeartbeatInterval = time.Millisecond

	processed, err := w.ProcessOne(context.Background())
	if !processed || err != nil {
		t.Fatalf("ProcessOne() = %v, %v; want processed without an error", processed, err)
	}
	select {
	case <-heartbeatCalled:
	default:
		t.Fatal("heartbeat was not called")
	}
	if got := <-canceled; !errors.Is(got, context.Canceled) {
		t.Fatalf("executor context error = %v, want context.Canceled", got)
	}
	assertJobStatus(t, store, jobs.StatusCancelled)
}

func TestProcessOneDoesNotAcknowledgeResultAfterHeartbeatError(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "lease lost", err: queue.ErrLeaseLost},
		{name: "store error", err: errors.New("heartbeat failed")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, started, canceled, heartbeatCalled := setupHeartbeatTest(t, func(context.Context, uuid.UUID, uuid.UUID, time.Duration) (bool, error) {
				return false, tt.err
			})
			w := New(store, registryWithExecutor(t, &waitForCancellationExecutor{started: started, canceled: canceled}), "worker", time.Second)
			w.HeartbeatInterval = time.Millisecond

			processed, err := w.ProcessOne(context.Background())
			if !processed || !errors.Is(err, tt.err) {
				t.Fatalf("ProcessOne() = %v, %v; want processed and %v", processed, err, tt.err)
			}
			select {
			case <-heartbeatCalled:
			default:
				t.Fatal("heartbeat was not called")
			}
			if got := <-canceled; !errors.Is(got, context.Canceled) {
				t.Fatalf("executor context error = %v, want context.Canceled", got)
			}
			assertJobStillRunning(t, store)
		})
	}
}

func TestRunRecoversExpiredLeases(t *testing.T) {
	store := &recoveryMemoryStore{
		Store:     memory.New(),
		recovered: make(chan []jobs.Job, 1),
	}
	enqueued, err := store.Enqueue(context.Background(), jobs.Job{
		TargetKind: jobs.TargetTask, TargetName: "never-claimed-by-runner", MaxAttempts: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := store.Claim(context.Background(), "crashed-worker", time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if claimed == nil {
		t.Fatal("expected to claim job before starting recovery")
	}
	time.Sleep(5 * time.Millisecond)

	w := New(store, executor.NewRegistry(), "reaper", time.Second)
	w.RecoveryInterval = time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	runDone := make(chan error, 1)
	go func() {
		runDone <- w.Run(ctx, time.Hour)
	}()

	select {
	case recovered := <-store.recovered:
		if len(recovered) != 1 || recovered[0].ID != enqueued.ID || recovered[0].Status != jobs.StatusQueued {
			t.Fatalf("unexpected recovered jobs: %+v", recovered)
		}
		cancel()
	case <-ctx.Done():
		t.Fatal("worker run did not recover expired lease")
	}
	if err := <-runDone; err != nil {
		t.Fatalf("Worker.Run() = %v", err)
	}

	got, err := store.Get(context.Background(), enqueued.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != jobs.StatusQueued || got.LeaseUntil != nil || got.LeaseToken != uuid.Nil {
		t.Fatalf("expired job was not returned to queue: %+v", got)
	}
}

type heartbeatMemoryStore struct {
	*memory.Store
	heartbeat func(context.Context, uuid.UUID, uuid.UUID, time.Duration) (bool, error)
}

func newHeartbeatMemoryStore() *heartbeatMemoryStore {
	return &heartbeatMemoryStore{Store: memory.New()}
}

func (s *heartbeatMemoryStore) Heartbeat(ctx context.Context, id uuid.UUID, leaseToken uuid.UUID, lease time.Duration) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if s.heartbeat != nil {
		cancelRequested, err := s.heartbeat(ctx, id, leaseToken, lease)
		if err != nil || !cancelRequested {
			return cancelRequested, err
		}
		if err := s.Store.CancelRequested(ctx, id); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

type recoveryMemoryStore struct {
	*memory.Store
	recovered chan []jobs.Job
}

func (s *recoveryMemoryStore) RecoverExpired(ctx context.Context, limit int) ([]jobs.Job, error) {
	recovered, err := s.Store.RecoverExpired(ctx, limit)
	if err == nil && len(recovered) > 0 {
		s.recovered <- recovered
	}
	return recovered, err
}

type waitForCancellationExecutor struct {
	started  chan<- struct{}
	canceled chan<- error
}

func (e *waitForCancellationExecutor) Execute(ctx context.Context, _ jobs.Job) (json.RawMessage, error) {
	e.started <- struct{}{}
	<-ctx.Done()
	e.canceled <- ctx.Err()
	return json.RawMessage(`{"stale":true}`), nil
}

func setupHeartbeatTest(t *testing.T, heartbeat func(context.Context, uuid.UUID, uuid.UUID, time.Duration) (bool, error)) (*heartbeatMemoryStore, chan struct{}, chan error, chan struct{}) {
	t.Helper()
	store := newHeartbeatMemoryStore()
	heartbeatCalled := make(chan struct{}, 1)
	store.heartbeat = func(ctx context.Context, id uuid.UUID, leaseToken uuid.UUID, lease time.Duration) (bool, error) {
		heartbeatCalled <- struct{}{}
		return heartbeat(ctx, id, leaseToken, lease)
	}
	if _, err := store.Enqueue(context.Background(), jobs.Job{
		TargetKind: jobs.TargetTask, TargetName: "wait", MaxAttempts: 1,
	}); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{}, 1)
	canceled := make(chan error, 1)
	return store, started, canceled, heartbeatCalled
}

func registryWithExecutor(t *testing.T, exec executor.Executor) *executor.Registry {
	t.Helper()
	reg := executor.NewRegistry()
	if err := reg.Register("wait", exec); err != nil {
		t.Fatal(err)
	}
	return reg
}

func assertJobStatus(t *testing.T, store *heartbeatMemoryStore, status jobs.Status) {
	t.Helper()
	job, err := store.List(context.Background(), status, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(job) != 1 {
		t.Fatalf("jobs with status %q = %d, want 1", status, len(job))
	}
	if status != jobs.StatusRunning && (job[0].LeaseUntil != nil || job[0].LeaseToken != uuid.Nil) {
		t.Fatalf("terminal job retained lease: %+v", job[0])
	}
}

func assertJobStillRunning(t *testing.T, store *heartbeatMemoryStore) {
	t.Helper()
	assertJobStatus(t, store, jobs.StatusRunning)
	job, err := store.List(context.Background(), jobs.StatusRunning, 1)
	if err != nil {
		t.Fatal(err)
	}
	if job[0].LeaseUntil == nil || job[0].LeaseToken == uuid.Nil {
		t.Fatalf("running job lost its lease: %+v", job[0])
	}
}

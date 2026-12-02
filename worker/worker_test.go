package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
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

func TestProcessOneRetriesUnexpectedExecutorError(t *testing.T) {
	store := memory.New()
	enqueued, err := store.Enqueue(context.Background(), jobs.Job{
		TargetKind: jobs.TargetTask, TargetName: "wait", MaxAttempts: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	reg := registryWithExecutor(t, executorFunc(func(context.Context, jobs.Job) (json.RawMessage, error) {
		return nil, errors.New("temporary failure")
	}))
	w := New(store, reg, "worker", time.Minute)
	w.RetryBaseDelay = time.Minute
	w.RetryMaxDelay = time.Minute
	w.Jitter = func() float64 { return 1 }

	processed, err := w.ProcessOne(context.Background())
	if !processed || err != nil {
		t.Fatalf("ProcessOne() = %v, %v", processed, err)
	}
	got, err := store.Get(context.Background(), enqueued.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != jobs.StatusQueued || got.Attempts != 1 || got.LastError != "temporary failure" ||
		!got.RunAt.After(time.Now()) {
		t.Fatalf("retryable failure state = %+v", got)
	}
}

func TestProcessOneExhaustsRetryableFailureOnFinalAttempt(t *testing.T) {
	store := memory.New()
	enqueued, err := store.Enqueue(context.Background(), jobs.Job{
		TargetKind: jobs.TargetTask, TargetName: "wait", MaxAttempts: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	reg := registryWithExecutor(t, executorFunc(func(context.Context, jobs.Job) (json.RawMessage, error) {
		return nil, errors.New("temporary failure")
	}))
	w := New(store, reg, "worker", time.Minute)

	processed, err := w.ProcessOne(context.Background())
	if !processed || err != nil {
		t.Fatalf("ProcessOne() = %v, %v", processed, err)
	}
	got, err := store.Get(context.Background(), enqueued.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != jobs.StatusFailed || got.Attempts != 1 || got.LastError != "temporary failure" {
		t.Fatalf("exhausted retry state = %+v", got)
	}
}

func TestProcessOneMakesPermanentErrorTerminal(t *testing.T) {
	store := memory.New()
	enqueued, err := store.Enqueue(context.Background(), jobs.Job{
		TargetKind: jobs.TargetTask, TargetName: "wait", MaxAttempts: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	reg := registryWithExecutor(t, executorFunc(func(context.Context, jobs.Job) (json.RawMessage, error) {
		return nil, executor.Permanent(errors.New("invalid input"))
	}))
	w := New(store, reg, "worker", time.Minute)

	processed, err := w.ProcessOne(context.Background())
	if !processed || err != nil {
		t.Fatalf("ProcessOne() = %v, %v", processed, err)
	}
	got, err := store.Get(context.Background(), enqueued.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != jobs.StatusFailed || got.Attempts != 1 || got.LastError != "invalid input" {
		t.Fatalf("permanent failure state = %+v", got)
	}
}

func TestProcessOneFailsUnknownTaskPermanently(t *testing.T) {
	store := memory.New()
	enqueued, err := store.Enqueue(context.Background(), jobs.Job{
		TargetKind: jobs.TargetTask, TargetName: "missing", MaxAttempts: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	w := New(store, executor.NewRegistry(), "worker", time.Minute)

	processed, err := w.ProcessOne(context.Background())
	if !processed || err != nil {
		t.Fatalf("ProcessOne() = %v, %v", processed, err)
	}
	got, err := store.Get(context.Background(), enqueued.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != jobs.StatusFailed || got.LastError != "unknown task: missing" {
		t.Fatalf("unknown task state = %+v", got)
	}
}

func TestProcessOneRecoversPanicAsRetryable(t *testing.T) {
	store := memory.New()
	enqueued, err := store.Enqueue(context.Background(), jobs.Job{
		TargetKind: jobs.TargetTask, TargetName: "wait", MaxAttempts: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	reg := registryWithExecutor(t, executorFunc(func(context.Context, jobs.Job) (json.RawMessage, error) {
		panic("unexpected")
	}))
	w := New(store, reg, "worker", time.Minute)
	w.Jitter = func() float64 { return 0 }

	processed, err := w.ProcessOne(context.Background())
	if !processed || err != nil {
		t.Fatalf("ProcessOne() = %v, %v", processed, err)
	}
	got, err := store.Get(context.Background(), enqueued.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != jobs.StatusQueued || got.LastError != "executor panic: unexpected" {
		t.Fatalf("panic state = %+v", got)
	}
}

func TestProcessOneTimesOutExecutorRetryably(t *testing.T) {
	store := memory.New()
	enqueued, err := store.Enqueue(context.Background(), jobs.Job{
		TargetKind: jobs.TargetTask, TargetName: "wait", MaxAttempts: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	reg := registryWithExecutor(t, executorFunc(func(ctx context.Context, _ jobs.Job) (json.RawMessage, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}))
	w := New(store, reg, "worker", time.Minute)
	w.ExecutionTimeout = time.Millisecond
	w.Jitter = func() float64 { return 0 }

	processed, err := w.ProcessOne(context.Background())
	if !processed || err != nil {
		t.Fatalf("ProcessOne() = %v, %v", processed, err)
	}
	got, err := store.Get(context.Background(), enqueued.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != jobs.StatusQueued || got.LastError != context.DeadlineExceeded.Error() {
		t.Fatalf("timeout state = %+v", got)
	}
}

func TestProcessOneRejectsInvalidAndOversizedResults(t *testing.T) {
	tests := []struct {
		name   string
		result json.RawMessage
		limit  int
	}{
		{name: "invalid JSON", result: json.RawMessage("{"), limit: 10},
		{name: "oversized JSON", result: json.RawMessage(`{"long":true}`), limit: 4},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := memory.New()
			enqueued, err := store.Enqueue(context.Background(), jobs.Job{
				TargetKind: jobs.TargetTask, TargetName: "wait", MaxAttempts: 2,
			})
			if err != nil {
				t.Fatal(err)
			}
			reg := registryWithExecutor(t, executorFunc(func(context.Context, jobs.Job) (json.RawMessage, error) {
				return tt.result, nil
			}))
			w := New(store, reg, "worker", time.Minute)
			w.MaxResultBytes = tt.limit
			processed, err := w.ProcessOne(context.Background())
			if !processed || err != nil {
				t.Fatalf("ProcessOne() = %v, %v", processed, err)
			}
			got, err := store.Get(context.Background(), enqueued.ID)
			if err != nil {
				t.Fatal(err)
			}
			if got.Status != jobs.StatusFailed {
				t.Fatalf("invalid result status = %q, want failed", got.Status)
			}
		})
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

func TestRunBoundsConcurrentExecutions(t *testing.T) {
	const jobCount = 6
	store := memory.New()
	for i := 0; i < jobCount; i++ {
		if _, err := store.Enqueue(context.Background(), jobs.Job{
			TargetKind: jobs.TargetTask, TargetName: "wait", MaxAttempts: 1,
		}); err != nil {
			t.Fatal(err)
		}
	}

	var active atomic.Int32
	var maximum atomic.Int32
	var completed atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	reg := registryWithExecutor(t, executorFunc(func(context.Context, jobs.Job) (json.RawMessage, error) {
		current := active.Add(1)
		for observed := maximum.Load(); current > observed && !maximum.CompareAndSwap(observed, current); observed = maximum.Load() {
		}
		time.Sleep(10 * time.Millisecond)
		active.Add(-1)
		if completed.Add(1) == jobCount {
			cancel()
		}
		return json.RawMessage(`{"ok":true}`), nil
	}))
	w := New(store, reg, "worker", time.Minute)
	w.Concurrency = 2
	w.RecoveryInterval = time.Hour
	w.ShutdownTimeout = time.Second

	if err := w.Run(ctx, time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if got := maximum.Load(); got != 2 {
		t.Fatalf("maximum concurrent executions = %d, want 2", got)
	}
	for _, status := range []jobs.Status{jobs.StatusSucceeded} {
		listed, err := store.List(context.Background(), status, jobCount)
		if err != nil {
			t.Fatal(err)
		}
		if len(listed) != jobCount {
			t.Fatalf("jobs with status %q = %d, want %d", status, len(listed), jobCount)
		}
	}
}

func TestRunCancelsExecutionsAfterShutdownGraceAndFinalizesRetry(t *testing.T) {
	for _, maxAttempts := range []int{1, 2} {
		t.Run(fmt.Sprintf("max_attempts_%d", maxAttempts), func(t *testing.T) {
			store := memory.New()
			enqueued, err := store.Enqueue(context.Background(), jobs.Job{
				TargetKind: jobs.TargetTask, TargetName: "wait", MaxAttempts: maxAttempts,
			})
			if err != nil {
				t.Fatal(err)
			}
			started := make(chan struct{}, 1)
			reg := registryWithExecutor(t, &waitForCancellationExecutor{
				started: started, canceled: make(chan error, 1),
			})
			w := New(store, reg, "worker", time.Minute)
			w.Concurrency = 1
			w.RecoveryInterval = time.Hour
			w.ShutdownTimeout = 5 * time.Millisecond

			ctx, cancel := context.WithCancel(context.Background())
			runDone := make(chan error, 1)
			go func() { runDone <- w.Run(ctx, time.Millisecond) }()
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("executor did not start")
			}
			cancel()
			if err := <-runDone; err != nil {
				t.Fatalf("Worker.Run() = %v", err)
			}

			got, err := store.Get(context.Background(), enqueued.ID)
			if err != nil {
				t.Fatal(err)
			}
			wantStatus := jobs.StatusQueued
			if maxAttempts == 1 {
				wantStatus = jobs.StatusFailed
			}
			if got.Status != wantStatus || got.LastError != "worker shutdown" {
				t.Fatalf("shutdown state = %+v, want status %q and worker shutdown error", got, wantStatus)
			}
		})
	}
}

func TestRunDrainsExecutionDuringShutdownGrace(t *testing.T) {
	store := memory.New()
	enqueued, err := store.Enqueue(context.Background(), jobs.Job{
		TargetKind: jobs.TargetTask, TargetName: "wait", MaxAttempts: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	reg := registryWithExecutor(t, executorFunc(func(context.Context, jobs.Job) (json.RawMessage, error) {
		started <- struct{}{}
		<-release
		return json.RawMessage(`{"done":true}`), nil
	}))
	w := New(store, reg, "worker", time.Minute)
	w.Concurrency = 1
	w.RecoveryInterval = time.Hour
	w.ShutdownTimeout = time.Second

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- w.Run(ctx, time.Millisecond) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("executor did not start")
	}
	cancel()
	select {
	case err := <-runDone:
		t.Fatalf("Worker.Run() returned before in-flight work drained: %v", err)
	case <-time.After(10 * time.Millisecond):
	}
	close(release)
	if err := <-runDone; err != nil {
		t.Fatalf("Worker.Run() = %v", err)
	}
	got, err := store.Get(context.Background(), enqueued.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != jobs.StatusSucceeded {
		t.Fatalf("drained job status = %q, want succeeded", got.Status)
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

type executorFunc func(context.Context, jobs.Job) (json.RawMessage, error)

func (f executorFunc) Execute(ctx context.Context, job jobs.Job) (json.RawMessage, error) {
	return f(ctx, job)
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

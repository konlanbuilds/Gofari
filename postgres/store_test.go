//go:build integration

package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/konlanbuilds/Gofari/executor"
	"github.com/konlanbuilds/Gofari/jobs"
	"github.com/konlanbuilds/Gofari/migrations"
	"github.com/konlanbuilds/Gofari/queue"
	"github.com/konlanbuilds/Gofari/worker"
	"github.com/pressly/goose/v3"
)

func testStore(t *testing.T) (queue.Store, *pgxpool.Pool) {
	t.Helper()
	databaseURL := os.Getenv("GOFARI_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("set GOFARI_TEST_DATABASE_URL to run PostgreSQL integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	adminPool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatalf("connect to PostgreSQL: %v", err)
	}
	schema := "gofari_test_" + uuid.NewString()
	if _, err := adminPool.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize()); err != nil {
		adminPool.Close()
		t.Fatalf("create isolated schema: %v", err)
	}

	testConfig, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		_, _ = adminPool.Exec(ctx, "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE")
		adminPool.Close()
		t.Fatalf("parse test database URL: %v", err)
	}
	testConfig.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, testConfig)
	if err != nil {
		_, _ = adminPool.Exec(ctx, "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE")
		adminPool.Close()
		t.Fatalf("connect to isolated schema: %v", err)
	}

	goose.SetBaseFS(migrations.FS)
	if err := goose.SetDialect("postgres"); err != nil {
		pool.Close()
		_, _ = adminPool.Exec(ctx, "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE")
		adminPool.Close()
		t.Fatalf("configure goose: %v", err)
	}
	db := sql.OpenDB(stdlib.GetConnector(*testConfig.ConnConfig))
	if err := goose.Up(db, "."); err != nil {
		db.Close()
		pool.Close()
		_, _ = adminPool.Exec(ctx, "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE")
		adminPool.Close()
		t.Fatalf("apply migrations: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close migration connection: %v", err)
	}

	t.Cleanup(func() {
		pool.Close()
		defer adminPool.Close()
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		if _, err := adminPool.Exec(cleanupCtx, "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE"); err != nil {
			t.Errorf("drop isolated schema: %v", err)
		}
	})
	return New(pool), pool
}

func enqueueTestJob(t *testing.T, store queue.Store, name string, maxAttempts int) jobs.Job {
	t.Helper()
	job, err := store.Enqueue(context.Background(), jobs.Job{
		TargetKind:  jobs.TargetTask,
		TargetName:  name,
		Payload:     []byte(`{"name":"` + name + `"}`),
		MaxAttempts: maxAttempts,
	})
	if err != nil {
		t.Fatalf("enqueue %q: %v", name, err)
	}
	return job
}

func claimTestJob(t *testing.T, store queue.Store, worker string, lease time.Duration) *jobs.Job {
	t.Helper()
	job, err := store.Claim(context.Background(), worker, lease)
	if err != nil {
		t.Fatalf("claim as %q: %v", worker, err)
	}
	if job == nil {
		t.Fatalf("claim as %q returned no job", worker)
	}
	return job
}

func TestPostgresEnqueueGetListAndIdempotentReplay(t *testing.T) {
	store, pool := testStore(t)
	ctx := context.Background()
	job := jobs.Job{
		TargetKind:     jobs.TargetTask,
		TargetName:     "idempotent-task",
		Payload:        json.RawMessage(`{"alpha":1,"beta":2}`),
		PayloadVersion: 3,
		IdempotencyKey: "stable-key",
		MaxAttempts:    4,
	}

	created, err := store.Enqueue(ctx, job)
	if err != nil {
		t.Fatalf("enqueue initial job: %v", err)
	}
	if created.Status != jobs.StatusQueued || created.Attempts != 0 ||
		created.PayloadVersion != job.PayloadVersion || created.IdempotencyKey != job.IdempotencyKey {
		t.Fatalf("created job = %#v", created)
	}

	replay := job
	replay.Payload = json.RawMessage(` { "beta": 2, "alpha": 1 } `)
	replayed, err := store.Enqueue(ctx, replay)
	if err != nil {
		t.Fatalf("replay equivalent payload: %v", err)
	}
	if replayed.ID != created.ID {
		t.Fatalf("replay ID = %s, want existing ID %s", replayed.ID, created.ID)
	}

	payloadMismatch := job
	payloadMismatch.Payload = json.RawMessage(`{"alpha":1,"beta":9}`)
	if _, err := store.Enqueue(ctx, payloadMismatch); !errors.Is(err, queue.ErrConflict) {
		t.Fatalf("payload mismatch error = %v, want ErrConflict", err)
	}
	versionMismatch := job
	versionMismatch.PayloadVersion++
	if _, err := store.Enqueue(ctx, versionMismatch); !errors.Is(err, queue.ErrConflict) {
		t.Fatalf("payload version mismatch error = %v, want ErrConflict", err)
	}

	otherTarget := job
	otherTarget.TargetName = "other-task"
	scoped, err := store.Enqueue(ctx, otherTarget)
	if err != nil {
		t.Fatalf("enqueue same key for another target: %v", err)
	}
	if scoped.ID == created.ID {
		t.Fatalf("idempotency key was not scoped by target")
	}

	got, err := store.Get(ctx, created.ID)
	if err != nil {
		t.Fatalf("get created job: %v", err)
	}
	if got.TargetName != job.TargetName || got.Status != jobs.StatusQueued || got.PayloadVersion != job.PayloadVersion {
		t.Fatalf("retrieved job = %#v", got)
	}
	listed, err := store.List(ctx, jobs.StatusQueued, 100)
	if err != nil {
		t.Fatalf("list queued jobs: %v", err)
	}
	listedTargets := 0
	for _, listedJob := range listed {
		if listedJob.TargetName == job.TargetName {
			listedTargets++
		}
	}
	if listedTargets != 1 {
		t.Fatalf("listed %d jobs for target %q, want 1 after replay", listedTargets, job.TargetName)
	}

	var count int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM jobs
		WHERE target_kind=$1 AND target_name=$2 AND idempotency_key=$3`,
		job.TargetKind, job.TargetName, job.IdempotencyKey).Scan(&count); err != nil {
		t.Fatalf("count idempotency rows: %v", err)
	}
	if count != 1 {
		t.Fatalf("database contains %d rows for idempotent submission, want 1", count)
	}
}

func TestPostgresConcurrentDuplicateSubmissions(t *testing.T) {
	store, pool := testStore(t)
	const submissions = 24
	base := jobs.Job{
		TargetKind:     jobs.TargetTask,
		TargetName:     "concurrent-idempotent-task",
		Payload:        json.RawMessage(`{"value":"same"}`),
		PayloadVersion: 1,
		IdempotencyKey: "concurrent-key",
	}

	start := make(chan struct{})
	results := make(chan jobs.Job, submissions)
	errs := make(chan error, submissions)
	var wg sync.WaitGroup
	for i := 0; i < submissions; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			job, err := store.Enqueue(context.Background(), base)
			if err != nil {
				errs <- err
				return
			}
			results <- job
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	close(errs)

	for err := range errs {
		t.Errorf("concurrent enqueue: %v", err)
	}
	var expectedID uuid.UUID
	for result := range results {
		if expectedID == uuid.Nil {
			expectedID = result.ID
			continue
		}
		if result.ID != expectedID {
			t.Errorf("concurrent enqueue returned ID %s, want shared ID %s", result.ID, expectedID)
		}
	}
	if expectedID == uuid.Nil {
		t.Fatal("no concurrent enqueue returned a job")
	}

	var count int
	if err := pool.QueryRow(context.Background(), `
		SELECT count(*) FROM jobs
		WHERE target_kind=$1 AND target_name=$2 AND idempotency_key=$3`,
		base.TargetKind, base.TargetName, base.IdempotencyKey).Scan(&count); err != nil {
		t.Fatalf("count concurrent idempotency rows: %v", err)
	}
	if count != 1 {
		t.Fatalf("concurrent submissions created %d rows, want 1", count)
	}
}

func TestPostgresConcurrentClaims(t *testing.T) {
	store, _ := testStore(t)
	const jobCount = 32
	const workerCount = 8
	for i := 0; i < jobCount; i++ {
		enqueueTestJob(t, store, fmt.Sprintf("claim-%02d", i), 3)
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	claimed := make(map[uuid.UUID]int, jobCount)
	errs := make(chan error, workerCount)
	for worker := 0; worker < workerCount; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			<-start
			for {
				job, err := store.Claim(context.Background(), fmt.Sprintf("worker-%d", worker), time.Minute)
				if err != nil {
					errs <- err
					return
				}
				if job == nil {
					return
				}
				mu.Lock()
				claimed[job.ID]++
				mu.Unlock()
			}
		}(worker)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent claim: %v", err)
	}

	if len(claimed) != jobCount {
		t.Fatalf("claimed %d distinct jobs, want %d", len(claimed), jobCount)
	}
	for id, count := range claimed {
		if count != 1 {
			t.Errorf("job %s claimed %d times, want exactly once", id, count)
		}
	}
}

func TestPostgresHeartbeatCancellationAndStaleFinalization(t *testing.T) {
	store, pool := testStore(t)
	ctx := context.Background()

	cancelJob := enqueueTestJob(t, store, "heartbeat-cancel", 2)
	claimed := claimTestJob(t, store, "worker-cancel", time.Minute)
	leaseBeforeHeartbeat := *claimed.LeaseUntil
	cancelRequested, err := store.Heartbeat(ctx, claimed.ID, claimed.LeaseToken, time.Minute)
	if err != nil || cancelRequested {
		t.Fatalf("initial heartbeat = (%v, %v), want (false, nil)", cancelRequested, err)
	}
	renewed, err := store.Get(ctx, claimed.ID)
	if err != nil {
		t.Fatalf("get after heartbeat: %v", err)
	}
	if renewed.LeaseUntil == nil || !renewed.LeaseUntil.After(leaseBeforeHeartbeat) {
		t.Fatalf("heartbeat lease_until = %v, want later than %v", renewed.LeaseUntil, leaseBeforeHeartbeat)
	}
	if err := store.CancelRequested(ctx, cancelJob.ID); err != nil {
		t.Fatalf("request cancellation: %v", err)
	}
	cancelRequested, err = store.Heartbeat(ctx, claimed.ID, claimed.LeaseToken, time.Minute)
	if err != nil || !cancelRequested {
		t.Fatalf("heartbeat after cancellation = (%v, %v), want (true, nil)", cancelRequested, err)
	}
	if err := store.AcknowledgeSuccess(ctx, claimed.ID, claimed.LeaseToken, []byte(`{"ignored":true}`)); err != nil {
		t.Fatalf("finalize cancelled job: %v", err)
	}
	got, err := store.Get(ctx, cancelJob.ID)
	if err != nil {
		t.Fatalf("get cancelled job: %v", err)
	}
	if got.Status != jobs.StatusCancelled || got.Result != nil || got.FinishedAt == nil {
		t.Fatalf("cancelled job = %#v; want cancelled with no result and a finish time", got)
	}

	cancelFailureJob := enqueueTestJob(t, store, "heartbeat-cancel-failure", 2)
	failureLease := claimTestJob(t, store, "worker-cancel-failure", time.Minute)
	if err := store.CancelRequested(ctx, cancelFailureJob.ID); err != nil {
		t.Fatalf("request failure-path cancellation: %v", err)
	}
	cancelRequested, err = store.Heartbeat(ctx, failureLease.ID, failureLease.LeaseToken, time.Minute)
	if err != nil || !cancelRequested {
		t.Fatalf("failure-path heartbeat = (%v, %v), want (true, nil)", cancelRequested, err)
	}
	if err := store.AcknowledgeFailure(ctx, failureLease.ID, failureLease.LeaseToken, "context canceled", nil); err != nil {
		t.Fatalf("finalize cancelled failure: %v", err)
	}
	got, err = store.Get(ctx, cancelFailureJob.ID)
	if err != nil {
		t.Fatalf("get cancelled failure job: %v", err)
	}
	if got.Status != jobs.StatusCancelled || got.LastError != "" || got.LeaseUntil != nil ||
		got.LeaseToken != uuid.Nil || got.WorkerID != "" || got.FinishedAt == nil {
		t.Fatalf("cancelled failure state = %#v", got)
	}

	staleJob := enqueueTestJob(t, store, "stale-token", 3)
	oldLease := claimTestJob(t, store, "worker-old", time.Minute)
	if _, err := pool.Exec(ctx, `UPDATE jobs SET lease_until = now() - interval '1 second' WHERE id = $1`, staleJob.ID); err != nil {
		t.Fatalf("expire lease: %v", err)
	}
	if recovered, err := store.RecoverExpired(ctx, 10); err != nil || len(recovered) != 1 {
		t.Fatalf("recover expired lease = (%d jobs, %v), want one job", len(recovered), err)
	}
	newLease := claimTestJob(t, store, "worker-new", time.Minute)
	if newLease.ID != staleJob.ID || newLease.LeaseToken == oldLease.LeaseToken {
		t.Fatalf("reclaim = (%s, %s), want same job with new lease token", newLease.ID, newLease.LeaseToken)
	}
	if err := store.AcknowledgeSuccess(ctx, staleJob.ID, oldLease.LeaseToken, []byte(`{"stale":true}`)); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("stale finalization error = %v, want ErrLeaseLost", err)
	}
	if err := store.AcknowledgeSuccess(ctx, staleJob.ID, newLease.LeaseToken, []byte(`{"ok":true}`)); err != nil {
		t.Fatalf("finalize with current lease: %v", err)
	}
}

func TestPostgresFailureRetryExhaustion(t *testing.T) {
	store, pool := testStore(t)
	ctx := context.Background()
	enqueued := enqueueTestJob(t, store, "retry-exhaustion", 2)

	first := claimTestJob(t, store, "worker-1", time.Minute)
	retryAt := time.Now().Add(time.Hour)
	if err := store.AcknowledgeFailure(ctx, first.ID, first.LeaseToken, "temporary", &retryAt); err != nil {
		t.Fatalf("acknowledge retryable failure: %v", err)
	}
	got, err := store.Get(ctx, enqueued.ID)
	if err != nil {
		t.Fatalf("get queued retry: %v", err)
	}
	if got.Status != jobs.StatusQueued || got.Attempts != 1 || got.LastError != "temporary" ||
		got.FinishedAt != nil || got.RunAt.Sub(retryAt) > time.Microsecond ||
		retryAt.Sub(got.RunAt) > time.Microsecond {
		t.Fatalf("retryable failure state = %#v", got)
	}

	if _, err := pool.Exec(ctx, `UPDATE jobs SET run_at = now() WHERE id = $1`, enqueued.ID); err != nil {
		t.Fatalf("make retry eligible: %v", err)
	}
	second := claimTestJob(t, store, "worker-2", time.Minute)
	if second.Attempts != 2 {
		t.Fatalf("second claim attempts = %d, want 2", second.Attempts)
	}
	retryAt = time.Now().Add(time.Hour)
	if err := store.AcknowledgeFailure(ctx, second.ID, second.LeaseToken, "exhausted", &retryAt); err != nil {
		t.Fatalf("acknowledge exhausted failure: %v", err)
	}
	got, err = store.Get(ctx, enqueued.ID)
	if err != nil {
		t.Fatalf("get failed job: %v", err)
	}
	if got.Status != jobs.StatusFailed || got.Attempts != 2 || got.LastError != "exhausted" || got.FinishedAt == nil {
		t.Fatalf("exhausted failure state = %#v", got)
	}
}

func TestPostgresExpiredLeaseRecovery(t *testing.T) {
	store, pool := testStore(t)
	ctx := context.Background()
	requeue := enqueueTestJob(t, store, "expired-requeue", 2)
	fail := enqueueTestJob(t, store, "expired-final", 1)
	cancel := enqueueTestJob(t, store, "expired-cancel", 2)

	claimTestJob(t, store, "worker-requeue", time.Minute)
	claimTestJob(t, store, "worker-final", time.Minute)
	claimTestJob(t, store, "worker-cancel", time.Minute)
	if err := store.CancelRequested(ctx, cancel.ID); err != nil {
		t.Fatalf("request cancellation before recovery: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE jobs SET lease_until = now() - interval '1 second' WHERE status = 'running'`); err != nil {
		t.Fatalf("expire leases: %v", err)
	}

	recovered, err := store.RecoverExpired(ctx, 10)
	if err != nil {
		t.Fatalf("recover expired leases: %v", err)
	}
	if len(recovered) != 3 {
		t.Fatalf("recovered %d jobs, want 3", len(recovered))
	}
	want := map[uuid.UUID]jobs.Status{
		requeue.ID: jobs.StatusQueued,
		fail.ID:    jobs.StatusFailed,
		cancel.ID:  jobs.StatusCancelled,
	}
	for _, job := range recovered {
		if status := want[job.ID]; status == "" || job.Status != status {
			t.Errorf("recovered job %s status = %q, want %q", job.ID, job.Status, status)
		}
		if job.LeaseUntil != nil || job.LeaseToken != uuid.Nil || job.WorkerID != "" {
			t.Errorf("recovered job %s retained lease fields: %#v", job.ID, job)
		}
	}
	for id, status := range want {
		job, err := store.Get(ctx, id)
		if err != nil {
			t.Errorf("get recovered job %s: %v", id, err)
			continue
		}
		if job.Status != status {
			t.Errorf("job %s status = %q, want %q", id, job.Status, status)
		}
	}
}

func TestPostgresManualRetryResetsAttemptBudget(t *testing.T) {
	store, _ := testStore(t)
	ctx := context.Background()
	enqueued := enqueueTestJob(t, store, "manual-retry", 2)
	claimed := claimTestJob(t, store, "worker", time.Minute)
	if err := store.AcknowledgeFailure(ctx, claimed.ID, claimed.LeaseToken, "permanent", nil); err != nil {
		t.Fatalf("fail job permanently: %v", err)
	}
	failed, err := store.Get(ctx, enqueued.ID)
	if err != nil {
		t.Fatalf("get failed job: %v", err)
	}

	if err := store.Retry(ctx, enqueued.ID); err != nil {
		t.Fatalf("retry failed job: %v", err)
	}
	retried, err := store.Get(ctx, enqueued.ID)
	if err != nil {
		t.Fatalf("get retried job: %v", err)
	}
	if retried.Status != jobs.StatusQueued || retried.Attempts != 0 || retried.LastError != "" ||
		retried.Result != nil || retried.FinishedAt != nil || retried.LeaseUntil != nil ||
		retried.LeaseToken != uuid.Nil || retried.WorkerID != "" || retried.CancelRequestedAt != nil {
		t.Fatalf("manual retry state = %#v", retried)
	}
	if failed.StartedAt == nil || retried.StartedAt == nil || !failed.StartedAt.Equal(*retried.StartedAt) {
		t.Fatalf("manual retry did not retain first start time: before=%v after=%v", failed.StartedAt, retried.StartedAt)
	}
	if err := store.Retry(ctx, enqueued.ID); !errors.Is(err, queue.ErrInvalidState) {
		t.Fatalf("retry of queued job = %v, want ErrInvalidState", err)
	}
}

func TestPostgresWorkerProcessesAndPersistsJob(t *testing.T) {
	store, _ := testStore(t)
	ctx := context.Background()
	enqueued := enqueueTestJob(t, store, "worker-success", 1)

	registry := executor.NewRegistry()
	if err := registry.Register("worker-success", &executor.TestSuccess{}); err != nil {
		t.Fatal(err)
	}
	runner := worker.New(store, registry, "integration-worker", time.Minute)
	processed, err := runner.ProcessOne(ctx)
	if err != nil || !processed {
		t.Fatalf("ProcessOne() = (%t, %v), want processed job", processed, err)
	}

	got, err := store.Get(ctx, enqueued.ID)
	if err != nil {
		t.Fatalf("get processed job: %v", err)
	}
	if got.Status != jobs.StatusSucceeded || got.Attempts != 1 || got.FinishedAt == nil {
		t.Fatalf("processed job state = %#v", got)
	}
	var result struct {
		OK bool `json:"ok"`
	}
	if err := json.Unmarshal(got.Result, &result); err != nil {
		t.Fatalf("decode stored result %q: %v", got.Result, err)
	}
	if !result.OK {
		t.Fatalf("stored result = %q, want ok=true", got.Result)
	}
}

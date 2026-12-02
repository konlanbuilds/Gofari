package main

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/konlanbuilds/Gofari/executor"
	"github.com/konlanbuilds/Gofari/internal/config"
	"github.com/konlanbuilds/Gofari/jobs"
	"github.com/konlanbuilds/Gofari/postgres"
	"github.com/konlanbuilds/Gofari/worker"
)

func logEvent(timeStamp time.Time, workerID string, event string, jobID uuid.UUID, target string, status string, extra string) {
	if extra == "" {
		fmt.Printf("[%s] [worker=%s] [event=%s] [job=%s] [target=%s] [status=%s]\n",
			timeStamp.Format("15:04:05.000"), workerID, event, jobID.String()[:8], target, status)
		return
	}
	fmt.Printf("[%s] [worker=%s] [event=%s] [job=%s] [target=%s] [status=%s] %s\n",
		timeStamp.Format("15:04:05.000"), workerID, event, jobID.String()[:8], target, status, extra)
}

func openStore(ctx context.Context, cfg config.Config) (*pgxpool.Pool, *postgres.Store, error) {
	poolConfig, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return nil, nil, fmt.Errorf("parse PostgreSQL configuration: %w", err)
	}
	poolConfig.MaxConns = int32(cfg.DBMaxConns)
	poolConfig.MinConns = int32(cfg.DBMinConns)

	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, nil, fmt.Errorf("ping PostgreSQL: %w", err)
	}
	return pool, postgres.New(pool), nil
}

func main() {
	cfg, err := config.Load()
	if err != nil {
		panic(err)
	}

	startupCtx, cancelStartup := context.WithTimeout(context.Background(), 10*time.Second)
	pool, store, err := openStore(startupCtx, cfg)
	cancelStartup()
	if err != nil {
		panic(err)
	}
	defer pool.Close()

	r := rand.New(rand.NewSource(time.Now().UnixNano()))

	reg := executor.NewRegistry()
	if err := reg.Register("test_success", &executor.TestSuccess{}); err != nil {
		panic(err)
	}
	if err := reg.Register("test_fail", &executor.TestFail{}); err != nil {
		panic(err)
	}

	numWorkers := cfg.WorkerConcurrency
	workers := make([]*worker.Worker, 0, numWorkers)
	for i := 0; i < numWorkers; i++ {
		workerID := fmt.Sprintf("%s-%d", cfg.WorkerID, i+1)
		w := worker.New(store, reg, workerID, cfg.WorkerLeaseDuration)
		w.HeartbeatInterval = cfg.WorkerLeaseHeartbeat
		w.RecoveryInterval = cfg.WorkerRecoveryInterval
		workers = append(workers, w)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(1)
	// Enqueue jobs
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				target := "test_success"
				if r.Intn(3) == 0 {
					target = "test_fail"
				}
				j := jobs.Job{
					TargetKind:     jobs.TargetTask,
					TargetName:     target,
					Payload:        []byte(`{}`),
					PayloadVersion: 1,
					MaxAttempts:    1,
				}
				enq, err := store.Enqueue(ctx, j)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					logEvent(time.Now(), "producer", "enqueue_error", uuid.Nil, target, "error", fmt.Sprintf("err=%v", err))
					continue
				}
				logEvent(time.Now(), "producer", "enqueued", enq.ID, enq.TargetName, string(enq.Status), "")
			}
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(cfg.WorkerRecoveryInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				recovered, err := store.RecoverExpired(ctx, 100)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					logEvent(time.Now(), "reaper", "recovery_error", uuid.Nil, "-", "error", fmt.Sprintf("err=%v", err))
					continue
				}
				for _, job := range recovered {
					logEvent(time.Now(), "reaper", "recovered", job.ID, job.TargetName, string(job.Status), "")
				}
			}
		}
	}()

	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		w := workers[i]
		workerID := fmt.Sprintf("worker-%d", i+1)
		go func(workerID string, w *worker.Worker) {
			defer wg.Done()
			ticker := time.NewTicker(cfg.WorkerPollInterval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					processed, err := w.ProcessOne(ctx)

					if err != nil {
						if ctx.Err() != nil {
							return
						}
						logEvent(time.Now(), workerID, "process_error", uuid.Nil, "-", "error", fmt.Sprintf("err=%v", err))
						continue
					}
					if !processed {
						continue
					}
					logEvent(time.Now(), workerID, "processed", uuid.Nil, "-", "ok", "")
				}
			}
		}(workerID, w)
	}

	<-ctx.Done()
	wg.Wait()
}

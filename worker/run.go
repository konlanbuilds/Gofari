package worker

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"time"

	"github.com/google/uuid"
	"github.com/konlanbuilds/Gofari/jobs"
)

type processResult struct {
	id  uuid.UUID
	err error
}

func (w *Worker) Run(ctx context.Context, pollInterval time.Duration) error {
	if pollInterval <= 0 {
		return errors.New("poll interval must be positive")
	}

	concurrency := w.Concurrency
	if concurrency < 1 {
		concurrency = 1
	}
	recoveryInterval := w.RecoveryInterval
	if recoveryInterval <= 0 {
		recoveryInterval = 10 * time.Second
	}
	recoveryBatch := w.RecoveryBatch
	if recoveryBatch < 1 {
		recoveryBatch = 100
	}

	recoveryCtx, stopRecovery := context.WithCancel(ctx)
	recoveryErrors := make(chan error, 1)
	recoveryDone := make(chan struct{})
	go w.runRecovery(recoveryCtx, recoveryInterval, recoveryBatch, recoveryErrors, recoveryDone)

	completed := make(chan processResult, concurrency)
	active := make(map[uuid.UUID]context.CancelCauseFunc, concurrency)
	claimsOpen := true
	var runErr error

	for claimsOpen {
		if ctx.Err() != nil {
			claimsOpen = false
		}

		if claimsOpen && len(active) < concurrency {
			job, err := w.Store.Claim(ctx, w.WorkerID, w.Lease)
			if err != nil {
				if ctx.Err() != nil {
					claimsOpen = false
				} else {
					runErr = err
					claimsOpen = false
				}
			} else if job != nil {
				jobCtx, cancelJob := context.WithCancelCause(context.WithoutCancel(ctx))
				active[job.ID] = cancelJob
				if ctx.Err() != nil {
					cancelJob(errWorkerShutdown)
					claimsOpen = false
				}
				go func(job *jobs.Job, jobCtx context.Context) {
					completed <- processResult{id: job.ID, err: w.processClaimed(jobCtx, job)}
				}(job, jobCtx)
				continue
			} else {
				claimsOpen = false
				wait := time.Duration(float64(pollInterval) * (0.5 + rand.Float64()))
				timer := time.NewTimer(wait)
				select {
				case <-timer.C:
					if ctx.Err() == nil && runErr == nil {
						claimsOpen = true
					}
				case result := <-completed:
					delete(active, result.id)
					if result.err != nil && runErr == nil {
						runErr = result.err
					}
					if ctx.Err() == nil && runErr == nil {
						claimsOpen = true
					}
				case err := <-recoveryErrors:
					if ctx.Err() == nil && runErr == nil {
						runErr = err
					}
				case <-ctx.Done():
				}
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				continue
			}
			continue
		}

		select {
		case result := <-completed:
			delete(active, result.id)
			if result.err != nil && runErr == nil {
				runErr = result.err
				claimsOpen = false
			}
		case err := <-recoveryErrors:
			if ctx.Err() == nil && runErr == nil {
				runErr = err
				claimsOpen = false
			}
		case <-ctx.Done():
			claimsOpen = false
		}
	}

	stopRecovery()
	<-recoveryDone
	if len(active) == 0 {
		return runErr
	}

	shutdownTimeout := w.ShutdownTimeout
	if shutdownTimeout <= 0 {
		shutdownTimeout = 20 * time.Second
	}
	timer := time.NewTimer(shutdownTimeout)
	defer timer.Stop()
	for len(active) > 0 {
		select {
		case result := <-completed:
			delete(active, result.id)
			if result.err != nil && runErr == nil {
				runErr = result.err
			}
		case <-timer.C:
			for _, cancel := range active {
				cancel(errWorkerShutdown)
			}
			for len(active) > 0 {
				result := <-completed
				delete(active, result.id)
				if result.err != nil && runErr == nil && !errors.Is(result.err, context.Canceled) {
					runErr = result.err
				}
			}
		}
	}
	return runErr
}

func (w *Worker) runRecovery(ctx context.Context, interval time.Duration, batch int, errCh chan<- error, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := w.Store.RecoverExpired(ctx, batch); err != nil {
				select {
				case errCh <- fmt.Errorf("recover expired jobs: %w", err):
				case <-ctx.Done():
				}
				return
			}
		}
	}
}

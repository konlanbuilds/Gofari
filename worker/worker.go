package worker

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/konlanbuilds/Gofari/executor"
	"github.com/konlanbuilds/Gofari/jobs"
	"github.com/konlanbuilds/Gofari/queue"
)

type Worker struct {
	Store             queue.Store
	Registry          *executor.Registry
	WorkerID          string
	Lease             time.Duration
	HeartbeatInterval time.Duration
	RecoveryInterval  time.Duration
}

func New(store queue.Store, reg *executor.Registry, workerID string, lease time.Duration) *Worker {
	if lease == 0 {
		lease = 30 * time.Second
	}
	return &Worker{
		Store:            store,
		Registry:         reg,
		WorkerID:         workerID,
		Lease:            lease,
		RecoveryInterval: 10 * time.Second,
	}
}

func (w *Worker) ProcessOne(ctx context.Context) (bool, error) {
	job, err := w.Store.Claim(ctx, w.WorkerID, w.Lease)
	if err != nil {
		return false, err
	}
	if job == nil {
		return false, nil
	}

	if job.TargetKind == jobs.TargetWorkflow {
		return true, w.Store.AcknowledgeFailure(ctx, job.ID, job.LeaseToken, "workflow not supported in v1", nil)
	}

	if w.Registry == nil {
		return true, w.Store.AcknowledgeFailure(ctx, job.ID, job.LeaseToken, "no executor registry", nil)
	}

	exec, ok := w.Registry.Resolve(job.TargetName)
	if !ok {
		return true, w.Store.AcknowledgeFailure(ctx, job.ID, job.LeaseToken, "unknown task: "+job.TargetName, nil)
	}

	execCtx, cancelExec := context.WithCancel(ctx)
	heartbeatCtx, stopHeartbeat := context.WithCancel(ctx)
	heartbeatEvents := make(chan heartbeatResult, 1)
	heartbeatDone := make(chan struct{})
	go w.heartbeat(heartbeatCtx, cancelExec, job, heartbeatEvents, heartbeatDone)

	var res json.RawMessage
	var execErr error
	func() {
		defer func() {
			stopHeartbeat()
			<-heartbeatDone
			cancelExec()
		}()
		res, execErr = exec.Execute(execCtx, *job)
	}()

	select {
	case result := <-heartbeatEvents:
		if result.err != nil {
			return true, result.err
		}
		if result.cancelRequested {
			return true, w.Store.AcknowledgeFailure(ctx, job.ID, job.LeaseToken, "", nil)
		}
	default:
	}

	if execErr != nil {
		return true, w.Store.AcknowledgeFailure(ctx, job.ID, job.LeaseToken, execErr.Error(), nil)
	}

	if res == nil {
		res = json.RawMessage("null")
	}
	if err := w.Store.AcknowledgeSuccess(ctx, job.ID, job.LeaseToken, res); err != nil {
		return true, err
	}
	return true, nil
}

type heartbeatResult struct {
	cancelRequested bool
	err             error
}

func (w *Worker) heartbeatInterval() time.Duration {
	if w.HeartbeatInterval > 0 {
		return w.HeartbeatInterval
	}

	interval := w.Lease / 3
	if interval <= 0 {
		return time.Nanosecond
	}
	return interval
}

func (w *Worker) heartbeat(ctx context.Context, cancelExec context.CancelFunc, job *jobs.Job, result chan<- heartbeatResult, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(w.heartbeatInterval())
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cancelRequested, err := w.Store.Heartbeat(ctx, job.ID, job.LeaseToken, w.Lease)
			if err != nil {
				if errors.Is(err, context.Canceled) && ctx.Err() != nil {
					return
				}
				cancelExec()
				result <- heartbeatResult{err: err}
				return
			}
			if cancelRequested {
				cancelExec()
				result <- heartbeatResult{cancelRequested: true}
				return
			}
		}
	}
}

func (w *Worker) Run(ctx context.Context, pollInterval time.Duration) error {
	if pollInterval <= 0 {
		return errors.New("poll interval must be positive")
	}

	recoveryInterval := w.RecoveryInterval
	if recoveryInterval <= 0 {
		recoveryInterval = 10 * time.Second
	}
	recoveryCtx, stopRecovery := context.WithCancel(ctx)
	recoveryErrors := make(chan error, 1)
	recoveryDone := make(chan struct{})
	go w.runRecovery(recoveryCtx, recoveryInterval, recoveryErrors, recoveryDone)
	defer func() {
		stopRecovery()
		<-recoveryDone
	}()

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-recoveryErrors:
			if ctx.Err() != nil {
				return nil
			}
			return err
		case <-ticker.C:
			if _, err := w.ProcessOne(ctx); err != nil {
				return err
			}
		}
	}
}

func (w *Worker) runRecovery(ctx context.Context, interval time.Duration, errCh chan<- error, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := w.Store.RecoverExpired(ctx, 100); err != nil {
				select {
				case errCh <- err:
				case <-ctx.Done():
				}
				return
			}
		}
	}
}

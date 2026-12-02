package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"runtime/debug"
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
	ExecutionTimeout  time.Duration
	RecoveryInterval  time.Duration
	RecoveryBatch     int
	Concurrency       int
	ShutdownTimeout   time.Duration
	RetryBaseDelay    time.Duration
	RetryMaxDelay     time.Duration
	MaxResultBytes    int
	Jitter            func() float64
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
		ExecutionTimeout: 5 * time.Minute,
		RecoveryInterval: 10 * time.Second,
		RecoveryBatch:    100,
		Concurrency:      4,
		ShutdownTimeout:  20 * time.Second,
		RetryBaseDelay:   time.Second,
		RetryMaxDelay:    5 * time.Minute,
		MaxResultBytes:   1024 * 1024,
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

	return true, w.processClaimed(ctx, job)
}

func (w *Worker) processClaimed(ctx context.Context, job *jobs.Job) error {
	if errors.Is(context.Cause(ctx), errWorkerShutdown) {
		return w.fail(ctx, job, errWorkerShutdown.Error(), false)
	}

	if job.TargetKind == jobs.TargetWorkflow {
		return w.fail(ctx, job, "workflow not supported in v1", true)
	}

	if w.Registry == nil {
		return w.fail(ctx, job, "no executor registry", true)
	}

	exec, ok := w.Registry.Resolve(job.TargetName)
	if !ok {
		return w.fail(ctx, job, "unknown task: "+job.TargetName, true)
	}

	execCtx, cancelTimeout := context.WithTimeout(ctx, w.executionTimeout())
	defer cancelTimeout()
	heartbeatCtx, stopHeartbeat := context.WithCancel(context.WithoutCancel(ctx))
	heartbeatEvents := make(chan heartbeatResult, 1)
	heartbeatDone := make(chan struct{})
	cancelExec := func() { cancelTimeout() }
	go w.heartbeat(heartbeatCtx, cancelExec, job, heartbeatEvents, heartbeatDone)

	var res json.RawMessage
	var execErr error
	func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				execErr = fmt.Errorf("executor panic: %v", recovered)
				log.Printf("worker panic job_id=%s target=%s attempt=%d worker=%s stack=%s",
					job.ID, job.TargetName, job.Attempts, w.WorkerID, debug.Stack())
			}
			stopHeartbeat()
			<-heartbeatDone
		}()
		res, execErr = exec.Execute(execCtx, *job)
	}()

	var heartbeatErr error
	cancelRequested := false
	select {
	case result := <-heartbeatEvents:
		heartbeatErr = result.err
		cancelRequested = result.cancelRequested
	default:
	}
	if heartbeatErr != nil {
		log.Printf("worker stale_or_heartbeat_error job_id=%s target=%s attempt=%d worker=%s error=%v",
			job.ID, job.TargetName, job.Attempts, w.WorkerID, heartbeatErr)
		return heartbeatErr
	}
	if cancelRequested {
		if err := w.ackFailure(ctx, job, "", nil); err != nil {
			return err
		}
		w.logOutcome(job, "cancelled", "")
		return nil
	}

	if execCtx.Err() == context.DeadlineExceeded {
		execErr = context.DeadlineExceeded
	}
	if errors.Is(context.Cause(ctx), errWorkerShutdown) {
		execErr = errWorkerShutdown
	}
	if execErr != nil {
		return w.fail(ctx, job, execErr.Error(), executor.IsPermanent(execErr))
	}

	if res == nil {
		res = json.RawMessage("null")
	}
	if !json.Valid(res) {
		return w.fail(ctx, job, "executor returned invalid JSON", true)
	}
	if len(res) > w.maxResultBytes() {
		return w.fail(ctx, job, fmt.Sprintf("executor result exceeds %d bytes", w.maxResultBytes()), true)
	}
	if err := w.ackSuccess(ctx, job, res); err != nil {
		if errors.Is(err, queue.ErrLeaseLost) {
			log.Printf("worker stale_completion job_id=%s target=%s attempt=%d worker=%s error=%v",
				job.ID, job.TargetName, job.Attempts, w.WorkerID, err)
		} else {
			log.Printf("worker success_ack_error job_id=%s target=%s attempt=%d worker=%s error=%v",
				job.ID, job.TargetName, job.Attempts, w.WorkerID, err)
		}
		return err
	}
	w.logOutcome(job, "succeeded", "")
	return nil
}

var errWorkerShutdown = errors.New("worker shutdown")

func (w *Worker) executionTimeout() time.Duration {
	if w.ExecutionTimeout > 0 {
		return w.ExecutionTimeout
	}
	return 5 * time.Minute
}

func (w *Worker) maxResultBytes() int {
	if w.MaxResultBytes > 0 {
		return w.MaxResultBytes
	}
	return 1024 * 1024
}

func (w *Worker) fail(ctx context.Context, job *jobs.Job, message string, permanent bool) error {
	var retryDelay *time.Duration
	if !permanent && job.Attempts < job.MaxAttempts {
		delay := executor.BackoffDelay(w.RetryBaseDelay, w.RetryMaxDelay, job.Attempts, w.Jitter)
		retryDelay = &delay
	}
	if err := w.ackFailure(ctx, job, message, retryDelay); err != nil {
		log.Printf("worker failure_ack_error job_id=%s target=%s attempt=%d worker=%s error=%v",
			job.ID, job.TargetName, job.Attempts, w.WorkerID, err)
		return err
	}
	outcome := "failed"
	if retryDelay != nil {
		outcome = "retry_scheduled"
	}
	w.logOutcome(job, outcome, message)
	return nil
}

func (w *Worker) ackSuccess(ctx context.Context, job *jobs.Job, result []byte) error {
	ackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return w.Store.AcknowledgeSuccess(ackCtx, job.ID, job.LeaseToken, result)
}

func (w *Worker) ackFailure(ctx context.Context, job *jobs.Job, message string, retryDelay *time.Duration) error {
	ackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return w.Store.AcknowledgeFailure(ackCtx, job.ID, job.LeaseToken, message, retryDelay)
}

func (w *Worker) logOutcome(job *jobs.Job, outcome, message string) {
	if message != "" {
		log.Printf("worker job_id=%s target=%s attempt=%d worker=%s outcome=%s error=%s",
			job.ID, job.TargetName, job.Attempts, w.WorkerID, outcome, message)
		return
	}
	log.Printf("worker job_id=%s target=%s attempt=%d worker=%s outcome=%s",
		job.ID, job.TargetName, job.Attempts, w.WorkerID, outcome)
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

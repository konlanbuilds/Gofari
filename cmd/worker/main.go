package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/konlanbuilds/Gofari/executor"
	"github.com/konlanbuilds/Gofari/internal/config"
	"github.com/konlanbuilds/Gofari/postgres"
	"github.com/konlanbuilds/Gofari/worker"
)

func openStore(ctx context.Context, cfg config.Config) (*pgxpool.Pool, *postgres.Store, error) {
	poolConfig, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return nil, nil, fmt.Errorf("parse PostgreSQL configuration: %w", err)
	}
	maxConns := cfg.DBMaxConns
	if _, configured := os.LookupEnv("GOFARI_DB_MAX_CONNS"); !configured && maxConns < cfg.WorkerConcurrency+5 {
		maxConns = cfg.WorkerConcurrency + 5
	}
	poolConfig.MaxConns = int32(maxConns)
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
	if err := run(); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	startupCtx, cancelStartup := context.WithTimeout(context.Background(), 10*time.Second)
	pool, store, err := openStore(startupCtx, cfg)
	cancelStartup()
	if err != nil {
		return err
	}
	defer pool.Close()

	reg := executor.NewRegistry()
	if err := reg.Register("test_success", &executor.TestSuccess{}); err != nil {
		return err
	}
	if err := reg.Register("test_fail", &executor.TestFail{}); err != nil {
		return err
	}

	w := worker.New(store, reg, cfg.WorkerID, cfg.WorkerLeaseDuration)
	w.HeartbeatInterval = cfg.WorkerLeaseHeartbeat
	w.ExecutionTimeout = cfg.WorkerExecutionTimeout
	w.RecoveryInterval = cfg.WorkerRecoveryInterval
	w.RecoveryBatch = cfg.WorkerRecoveryBatch
	w.Concurrency = cfg.WorkerConcurrency
	w.ShutdownTimeout = cfg.WorkerShutdownTimeout
	w.RetryBaseDelay = cfg.RetryBaseDelay
	w.RetryMaxDelay = cfg.RetryMaxDelay
	w.MaxResultBytes = cfg.JobMaxResultBytes

	ctx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	go func() {
		<-ctx.Done()
		stopSignals()
	}()

	log.Printf("worker started worker=%s concurrency=%d", cfg.WorkerID, cfg.WorkerConcurrency)
	if err := w.Run(ctx, cfg.WorkerPollInterval); err != nil {
		return fmt.Errorf("worker stopped: %w", err)
	}
	log.Printf("worker stopped worker=%s", cfg.WorkerID)
	return nil
}

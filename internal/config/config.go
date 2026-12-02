package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"
)

type Config struct {
	DatabaseURL            string
	APIAddr                string
	WorkerConcurrency      int
	WorkerPollInterval     time.Duration
	WorkerLeaseDuration    time.Duration
	WorkerLeaseHeartbeat   time.Duration
	WorkerRecoveryInterval time.Duration
	WorkerShutdownTimeout  time.Duration
	WorkerExecutionTimeout time.Duration
	WorkerRecoveryBatch    int
	JobMaxResultBytes      int
	RetryBaseDelay         time.Duration
	RetryMaxDelay          time.Duration
	WorkerID               string
	DBMaxConns             int
	DBMinConns             int
}

func Load() (Config, error) {
	config := Config{
		DatabaseURL:            os.Getenv("GOFARI_DATABASE_URL"),
		APIAddr:                get("GOFARI_API_ADDR", "127.0.0.1:8080"),
		WorkerConcurrency:      getInt("GOFARI_WORKER_CONCURRENCY", 4),
		WorkerPollInterval:     getDuration("GOFARI_WORKER_POLL_INTERVAL", time.Second),
		WorkerLeaseDuration:    getDuration("GOFARI_WORKER_LEASE_DURATION", 30*time.Second),
		WorkerLeaseHeartbeat:   getDuration("GOFARI_WORKER_LEASE_HEARTBEAT", 10*time.Second),
		WorkerRecoveryInterval: getDuration("GOFARI_WORKER_RECOVERY_INTERVAL", 10*time.Second),
		WorkerShutdownTimeout:  getDuration("GOFARI_WORKER_SHUTDOWN_TIMEOUT", 20*time.Second),
		WorkerExecutionTimeout: getDuration("GOFARI_WORKER_EXECUTION_TIMEOUT", 5*time.Minute),
		WorkerRecoveryBatch:    getInt("GOFARI_WORKER_RECOVERY_BATCH", 100),
		JobMaxResultBytes:      getInt("GOFARI_JOB_MAX_RESULT_BYTES", 1048576),
		RetryBaseDelay:         getDuration("GOFARI_RETRY_BASE_DELAY", time.Second),
		RetryMaxDelay:          getDuration("GOFARI_RETRY_MAX_DELAY", 5*time.Minute),
		WorkerID:               get("GOFARI_WORKER_ID", defaultWorkerID()),
		DBMaxConns:             getInt("GOFARI_DB_MAX_CONNS", 10),
		DBMinConns:             getInt("GOFARI_DB_MIN_CONNS", 1),
	}
	if err := config.Validate(); err != nil {
		return Config{}, err
	}
	return config, nil
}

func (c Config) Validate() error {
	if c.DatabaseURL == "" {
		return errors.New("GOFARI_DATABASE_URL is required")
	}
	if c.WorkerConcurrency < 1 || c.WorkerConcurrency > 1024 {
		return errors.New("worker concurrency must be between 1 and 1024")
	}
	if c.WorkerPollInterval < 100*time.Millisecond {
		return errors.New("worker poll interval must be at least 100ms")
	}
	if c.WorkerLeaseDuration < 5*time.Second {
		return errors.New("worker lease duration must be at least 5s")
	}
	if c.WorkerLeaseHeartbeat <= 0 || c.WorkerLeaseHeartbeat >= c.WorkerLeaseDuration/2 {
		return errors.New("worker lease heartbeat must be less than half the lease duration")
	}
	if c.WorkerRecoveryInterval <= 0 {
		return errors.New("worker recovery interval must be a positive duration")
	}
	if c.WorkerShutdownTimeout <= 0 {
		return errors.New("worker shutdown timeout must be a positive number")
	}
	if c.WorkerExecutionTimeout <= 0 {
		return errors.New("worker execution timeout must be a positive duration")
	}
	if c.WorkerRecoveryBatch <= 0 {
		return errors.New("worker recovery batch must be positive")
	}
	if c.JobMaxResultBytes <= 0 {
		return errors.New("job max result bytes must be positive")
	}
	if c.RetryBaseDelay <= 0 {
		return errors.New("retry base delay must be a positive duration")
	}
	if c.RetryMaxDelay <= 0 {
		return errors.New("retry max delay must be a positive duration")
	}
	if c.RetryMaxDelay < c.RetryBaseDelay {
		return errors.New("retry max delay must be greater than or equal to retry base delay")
	}
	if c.WorkerID == "" {
		return errors.New("worker ID must not be empty")
	}
	if c.DBMinConns < 0 || c.DBMaxConns < 1 || c.DBMaxConns > int(^uint32(0)>>1) ||
		c.DBMinConns > c.DBMaxConns {
		return errors.New("database connection limits are invalid")
	}
	return nil
}

func defaultWorkerID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "localhost"
	}
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), uuid.NewString()[:8])
}

func get(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return fallback
}

func getInt(key string, fallback int) int {
	value, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}
	n, err := strconv.Atoi(value)
	if err != nil {
		return 0
	}
	return n
}

func getDuration(key string, fallback time.Duration) time.Duration {
	value, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return 0
	}
	return d
}

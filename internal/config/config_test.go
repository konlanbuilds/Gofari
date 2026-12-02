package config

import (
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	t.Setenv("GOFARI_DATABASE_URL", "postgres://localhost/gofari")
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if c.WorkerConcurrency != 4 || c.WorkerLeaseDuration != 30*time.Second {
		t.Fatalf("unexpected defaults: %+v", c)
	}
	if c.WorkerLeaseHeartbeat != 10*time.Second || c.WorkerRecoveryInterval != 10*time.Second ||
		c.DBMaxConns != 10 || c.DBMinConns != 1 {
		t.Fatalf("unexpected extended defaults: %+v", c)
	}
	if c.WorkerExecutionTimeout != 5*time.Minute || c.WorkerRecoveryBatch != 100 ||
		c.JobMaxResultBytes != 1048576 || c.RetryBaseDelay != time.Second ||
		c.RetryMaxDelay != 5*time.Minute {
		t.Fatalf("unexpected execution and retry defaults: %+v", c)
	}
	if c.WorkerID == "" {
		t.Fatal("worker ID is empty")
	}
}

func TestLoadValidation(t *testing.T) {
	t.Setenv("GOFARI_DATABASE_URL", "postgres://localhost/gofari")
	t.Setenv("GOFARI_WORKER_CONCURRENCY", "0")
	if _, err := Load(); err == nil {
		t.Fatal("expected validation error")
	}
}

func TestLoadRejectsInvalidHeartbeat(t *testing.T) {
	t.Setenv("GOFARI_DATABASE_URL", "postgres://localhost/gofari")
	t.Setenv("GOFARI_WORKER_LEASE_HEARTBEAT", "20s")
	if _, err := Load(); err == nil {
		t.Fatal("expected heartbeat validation error")
	}
}

func TestLoadRejectsInvalidRecoveryInterval(t *testing.T) {
	t.Setenv("GOFARI_DATABASE_URL", "postgres://localhost/gofari")
	t.Setenv("GOFARI_WORKER_RECOVERY_INTERVAL", "0s")
	if _, err := Load(); err == nil {
		t.Fatal("expected recovery interval validation error")
	}
}

func TestLoadRejectsInvalidExecutionAndRetrySettings(t *testing.T) {
	tests := []struct {
		name  string
		key   string
		value string
	}{
		{name: "worker execution timeout", key: "GOFARI_WORKER_EXECUTION_TIMEOUT", value: "0s"},
		{name: "worker recovery batch", key: "GOFARI_WORKER_RECOVERY_BATCH", value: "0"},
		{name: "job max result bytes", key: "GOFARI_JOB_MAX_RESULT_BYTES", value: "-1"},
		{name: "retry base delay", key: "GOFARI_RETRY_BASE_DELAY", value: "0s"},
		{name: "retry max delay", key: "GOFARI_RETRY_MAX_DELAY", value: "0s"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("GOFARI_DATABASE_URL", "postgres://localhost/gofari")
			t.Setenv(tt.key, tt.value)
			if _, err := Load(); err == nil {
				t.Fatalf("expected validation error for %s", tt.key)
			}
		})
	}
}

func TestLoadRejectsRetryMaxDelayBelowBaseDelay(t *testing.T) {
	t.Setenv("GOFARI_DATABASE_URL", "postgres://localhost/gofari")
	t.Setenv("GOFARI_RETRY_BASE_DELAY", "2s")
	t.Setenv("GOFARI_RETRY_MAX_DELAY", "1s")
	if _, err := Load(); err == nil {
		t.Fatal("expected retry max delay validation error")
	}
}

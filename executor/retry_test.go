package executor

import (
	"math"
	"testing"
	"time"
)

func TestBackoffDelayExponentialAndCapped(t *testing.T) {
	zero := func() float64 { return 0 }
	one := func() float64 { return 1 }

	tests := []struct {
		attempt int
		want    time.Duration
	}{
		{0, time.Second},
		{1, time.Second},
		{2, 2 * time.Second},
		{3, 4 * time.Second},
		{5, 16 * time.Second},
		{20, 5 * time.Minute},
	}
	for _, tt := range tests {
		if got := BackoffDelay(time.Second, 5*time.Minute, tt.attempt, one); got != tt.want {
			t.Errorf("attempt %d: got %v, want %v", tt.attempt, got, tt.want)
		}
		if got := BackoffDelay(time.Second, 5*time.Minute, tt.attempt, zero); got != 0 {
			t.Errorf("attempt %d: expected zero jitter, got %v", tt.attempt, got)
		}
	}
}

func TestBackoffFullJitterRange(t *testing.T) {
	base, maximum := time.Second, 10*time.Second
	for _, sample := range []float64{0, 0.25, 0.5, 0.999, 1, -1, 2, math.NaN()} {
		random := func() float64 { return sample }
		got := BackoffDelay(base, maximum, 3, random)
		cap := 4 * time.Second
		if got < 0 || got > cap {
			t.Errorf("sample %v produced out-of-range delay %v", sample, got)
		}
	}
}

func TestBackoffOverflowAndPolicy(t *testing.T) {
	if got := BackoffDelay(time.Duration(math.MaxInt64), time.Duration(math.MaxInt64), 100, func() float64 { return 1 }); got > time.Duration(math.MaxInt64) {
		t.Fatalf("overflowed: %v", got)
	}
	if got := BackoffDelay(time.Second, 100*time.Nanosecond, 1, func() float64 { return 1 }); got != 100*time.Nanosecond {
		t.Fatalf("base above maximum: got %v", got)
	}
}

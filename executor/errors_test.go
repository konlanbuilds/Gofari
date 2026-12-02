package executor

import (
	"errors"
	"fmt"
	"testing"
)

func TestPermanentAndRetryableClassification(t *testing.T) {
	base := errors.New("base")

	permanent := Permanent(base)
	if !IsPermanent(permanent) {
		t.Fatal("Permanent error was not classified permanent")
	}
	if IsRetryable(permanent) {
		t.Fatal("Permanent error was classified retryable")
	}
	if !errors.Is(permanent, base) {
		t.Fatal("Permanent error did not preserve the wrapped error")
	}

	retryable := Retryable(fmt.Errorf("wrapped: %w", permanent))
	if IsPermanent(retryable) {
		t.Fatal("Retryable must override permanent classification")
	}
	if !IsRetryable(retryable) {
		t.Fatal("Retryable error was not classified retryable")
	}

	var classified *Error
	if !errors.As(permanent, &classified) {
		t.Fatal("classification did not support errors.As")
	}
	if !classified.Permanent {
		t.Fatal("errors.As found the wrong classification")
	}
}

func TestNilClassification(t *testing.T) {
	if Permanent(nil) != nil {
		t.Fatal("Permanent(nil) must remain nil")
	}
	if Retryable(nil) != nil {
		t.Fatal("Retryable(nil) must remain nil")
	}
	if IsPermanent(nil) {
		t.Fatal("nil error must not be permanent")
	}
	if IsRetryable(nil) {
		t.Fatal("nil error must not be retryable")
	}
	if !IsRetryable(errors.New("unknown")) {
		t.Fatal("unknown errors must be retryable")
	}
}

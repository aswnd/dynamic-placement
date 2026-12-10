package retry

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestDoRetriesRetryableErrorsUntilSuccess(t *testing.T) {
	t.Parallel()

	retryableErr := errors.New("retryable")
	attempts := 0
	err := Do(context.Background(), Backoff{Initial: time.Nanosecond, Maximum: time.Nanosecond},
		func(err error) bool { return errors.Is(err, retryableErr) },
		func() error {
			attempts++
			if attempts < 3 {
				return retryableErr
			}
			return nil
		})
	if err != nil {
		t.Fatalf("Do() error = %v", err)
	}
	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}
}

func TestDoReturnsNonRetryableError(t *testing.T) {
	t.Parallel()

	terminalErr := errors.New("terminal")
	attempts := 0
	err := Do(context.Background(), Backoff{Initial: time.Hour, Maximum: time.Hour},
		func(error) bool { return false },
		func() error {
			attempts++
			return terminalErr
		})
	if !errors.Is(err, terminalErr) {
		t.Fatalf("Do() error = %v, want %v", err, terminalErr)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
}

func TestDoStopsWaitingWhenContextIsCanceled(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	attempted := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- Do(ctx, Backoff{Initial: time.Hour, Maximum: time.Hour},
			func(error) bool { return true },
			func() error {
				close(attempted)
				return errors.New("retryable")
			})
	}()
	<-attempted
	cancel()

	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Do() error = %v, want context.Canceled", err)
	}
}

func TestWaitReturnsCanceledForAlreadyCanceledContext(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := Wait(ctx, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("Wait() error = %v, want context.Canceled", err)
	}
}

func TestWaitReturnsNilWhenDelayElapses(t *testing.T) {
	t.Parallel()

	if err := Wait(context.Background(), 0); err != nil {
		t.Fatalf("Wait() error = %v, want nil", err)
	}
}

// Package retry runs fallible operations with context-aware exponential backoff.
package retry

import (
	"context"
	"time"
)

// Backoff configures the delay between attempts. The first attempt runs
// immediately; subsequent delays double until Maximum is reached.
type Backoff struct {
	Initial time.Duration
	Maximum time.Duration
}

// Do runs operation until it succeeds, returns a non-retryable error, or ctx
// is canceled. retryable is only called for non-nil operation errors.
func Do(
	ctx context.Context,
	backoff Backoff,
	retryable func(error) bool,
	operation func() error,
) error {
	if backoff.Initial <= 0 || backoff.Maximum <= 0 {
		panic("retry backoff durations must be positive")
	}

	delay := min(backoff.Initial, backoff.Maximum)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := operation()
		if err == nil || !retryable(err) {
			return err
		}
		if err := Wait(ctx, delay); err != nil {
			return err
		}
		if delay >= backoff.Maximum-delay {
			delay = backoff.Maximum
		} else {
			delay *= 2
		}
	}
}

// Wait blocks for delay or until ctx is canceled. It returns nil when the
// delay elapses and the context error when cancellation ends the wait.
func Wait(ctx context.Context, delay time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

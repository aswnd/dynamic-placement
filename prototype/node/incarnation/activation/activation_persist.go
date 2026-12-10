package activation

import (
	"context"
	"time"

	"prototype/internal/object_sdk/storage"
	"prototype/internal/retry"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	persistInitialBackoff = 100 * time.Millisecond
	persistMaxBackoff     = 2 * time.Second
	persistAttemptTimeout = 10 * time.Second
)

func (o *Activation) persistChanges(startupOrServingCtx context.Context, batch storage.ChangeBatch) error {
	if o.checkFenced() {
		return status.Error(codes.FailedPrecondition, "runtime fenced before persistence")
	}
	if batch.Noop {
		return nil
	}

	err := retry.Do(startupOrServingCtx, retry.Backoff{
		Initial: persistInitialBackoff,
		Maximum: persistMaxBackoff,
	}, retryablePersistError, func() error {
		if o.checkFenced() {
			return status.Error(codes.FailedPrecondition, "runtime fenced before persistence attempt")
		}
		attemptCtx, cancelAttempt := context.WithTimeout(startupOrServingCtx, persistAttemptTimeout)
		defer cancelAttempt()
		var err error
		_, err = o.appendChanges(
			attemptCtx,
			o.placement,
			batch.Sequence,
			o.activationGeneration,
			batch.Changes,
		)
		return err
	})
	if err != nil && err == startupOrServingCtx.Err() {
		return status.FromContextError(startupOrServingCtx.Err()).Err()
	}
	return err
}

func retryablePersistError(err error) bool {
	code := status.Code(err)
	return code == codes.Unavailable || code == codes.DeadlineExceeded
}

func runtimePersistenceError(err error, mayHaveExecuted bool) error {
	if mayHaveExecuted {
		return status.Error(codes.Unknown, "persist object changes after object execution")
	}
	switch status.Code(err) {
	case codes.FailedPrecondition, codes.NotFound:
		return status.Error(codes.Aborted, "runtime cannot persist the requested object epoch")
	case codes.Canceled, codes.DeadlineExceeded:
		return status.Error(status.Code(err), "persist object changes")
	case codes.AlreadyExists, codes.DataLoss, codes.Unknown:
		return status.Error(codes.Internal, "durability returned an invalid append result")
	case codes.Internal:
		return status.Error(codes.Internal, "persist object changes")
	default:
		return status.Error(codes.Unknown, "persist object changes")
	}
}

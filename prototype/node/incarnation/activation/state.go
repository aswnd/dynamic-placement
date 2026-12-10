package activation

import (
	"context"
	"errors"
	"fmt"
	"math"

	"prototype/internal/object_sdk/storage"
	"prototype/internal/retry"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	errObjectNotFound           = errors.New("object state not found")
	errStaleObjectEpoch         = errors.New("stale object epoch")
	errStaleActivation          = errors.New("stale activation generation")
	errCorruptMaterializedState = errors.New("corrupt materialized state")
	errDurabilityInternal       = errors.New("internal durability invariant violated")
)

type recoveredState struct {
	ObjectEpoch   uint64
	Sequence      uint64
	GarageThrough uint64
	Values        map[string][]byte
	UploadBacklog []storage.ChangeBatch
}

func (o *Activation) prepareStorage(startupCtx context.Context) error {
	var state recoveredState
	err := retry.Do(startupCtx, retry.Backoff{
		Initial: openInitialBackoff,
		Maximum: openMaxBackoff,
	}, func(err error) bool {
		code := status.Code(err)
		return code == codes.Unavailable || code == codes.DeadlineExceeded
	}, func() error {
		attemptCtx, cancelAttempt := context.WithTimeout(startupCtx, openAttemptTimeout)
		defer cancelAttempt()

		var err error
		if err := o.initializeObjectEpoch(attemptCtx, o.placement); err != nil {
			return err
		}

		opened, err := o.open(
			attemptCtx,
			o.placement.GetObjectKind(),
			o.placement.GetObjectId(),
			o.placement.GetObjectEpoch(),
			o.activationGeneration,
		)
		if errors.Is(err, errObjectNotFound) {
			return status.Error(codes.DataLoss, "successfully initialized object epoch is missing committed durability state")
		}
		if err != nil {
			return runtimeOpenPostgresError(attemptCtx, err)
		}
		if opened.ObjectEpoch == 0 {
			return status.Error(codes.Internal, "opened durability state has no object epoch")
		}
		state = opened
		return nil
	})
	if err != nil && err == startupCtx.Err() {
		return status.FromContextError(startupCtx.Err()).Err()
	}
	if err != nil {
		return fmt.Errorf("open: %w", err)
	}
	if state.ObjectEpoch != o.placement.GetObjectEpoch() || state.Sequence >= uint64(math.MaxInt64) {
		return status.Error(codes.DataLoss, "durability returned invalid object state")
	}
	o.storage.Restore(state.Values, state.Sequence)
	o.garageThrough = state.GarageThrough
	o.uploadBacklog = state.UploadBacklog
	return nil
}

func runtimeOpenPostgresError(startupCtx context.Context, err error) error {
	if startupCtx.Err() != nil {
		return status.FromContextError(startupCtx.Err()).Err()
	}
	switch {
	case errors.Is(err, errStaleObjectEpoch), errors.Is(err, errStaleActivation):
		return status.Error(codes.Aborted, "durability cannot open the requested object epoch")
	case errors.Is(err, errCorruptMaterializedState):
		return status.Error(codes.DataLoss, "durability returned invalid object state")
	case errors.Is(err, errDurabilityInternal):
		return status.Error(codes.Internal, "open durable object state")
	default:
		return status.Error(codes.Unavailable, "open durable object state")
	}
}

package activation

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Seal closes the activation's local PostgreSQL epoch against all future
// writes and returns its immutable final sequence.
func (o *Activation) Seal(ctx context.Context) (uint64, error) {
	sequence, err := sealObjectEpoch(
		ctx,
		o.pool,
		o.placement.GetObjectKind(),
		o.placement.GetObjectId(),
		o.placement.GetObjectEpoch(),
	)
	if err == nil {
		return sequence, nil
	}
	if ctx.Err() != nil {
		return 0, status.FromContextError(ctx.Err()).Err()
	}
	switch {
	case errors.Is(err, errObjectNotFound):
		return 0, status.Error(codes.DataLoss, "object epoch disappeared before seal")
	case errors.Is(err, errStaleObjectEpoch):
		return 0, status.Error(codes.FailedPrecondition, "object epoch is already sealed")
	case errors.Is(err, errDurabilityInternal):
		return 0, status.Error(codes.Internal, "seal object epoch")
	default:
		return 0, status.Error(codes.Unavailable, "seal object epoch")
	}
}

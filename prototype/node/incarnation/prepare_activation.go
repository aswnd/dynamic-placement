package incarnation

import (
	"context"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/grpcidentity"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// PrepareActivation starts the normal activation startup and recovery path but
// does not wait for readiness or enqueue an object invocation.
func (r *Incarnation) PrepareActivation(requestCtx context.Context, placement *nodev1.Placement) error {
	if err := r.validatePlacement(placement); err != nil {
		return err
	}
	_, err := r.getOrCreateActivation(requestCtx, placement)
	return err
}

func (r *Incarnation) notifyPrepareActivation(
	ctx context.Context,
	placement *nodev1.Placement,
) error {
	if r.connections == nil {
		return status.Error(codes.Internal, "runtime has no node connection cache")
	}
	connection, err := r.connections.Get(
		placement.GetRuntimeAddress(),
		grpcidentity.Node(placement.GetRuntimeId()),
	)
	if err != nil {
		return status.Error(codes.Unavailable, "connect to relocation target")
	}

	_, err = nodev1.NewNodeServiceClient(connection).InternalPrepareActivation(ctx, placement)
	if grpcidentity.IsMismatch(err) {
		return status.Error(codes.Aborted, "relocation target identity mismatch")
	}
	return err
}

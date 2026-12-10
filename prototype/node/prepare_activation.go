package node

import (
	"context"

	nodev1 "prototype/api/node/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// InternalPrepareActivation starts recovery for an already-committed local
// placement without invoking object code or waiting for recovery to finish.
func (n *Node) InternalPrepareActivation(
	requestCtx context.Context,
	placement *nodev1.Placement,
) (*nodev1.InternalPrepareActivationResponse, error) {
	if placement == nil {
		return nil, status.Error(codes.InvalidArgument, "placement is absent")
	}
	if placement.GetClusterId() != n.clusterID {
		return nil, status.Error(codes.Aborted, "runtime belongs to another cluster")
	}
	current := n.active.Load()
	if current == nil {
		return nil, status.Error(codes.Unavailable, "runtime has no active incarnation")
	}
	if err := current.PrepareActivation(requestCtx, placement); err != nil {
		return nil, err
	}
	return &nodev1.InternalPrepareActivationResponse{}, nil
}

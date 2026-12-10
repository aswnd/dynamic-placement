package node

import (
	"context"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/validation"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// InternalRelocate resolves the object only to verify that this exact node owns
// it. Relocation is never forwarded to another node.
func (n *Node) InternalRelocate(
	requestCtx context.Context,
	request *nodev1.InternalRelocateRequest,
) (*nodev1.InternalRelocateResponse, error) {
	if request == nil {
		return nil, status.Error(codes.InvalidArgument, "request is absent")
	}
	objectKind, err := validation.ValidateObjectKind(request.GetObjectKind())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	targetClusterID, err := validation.ValidateClusterID(request.GetTargetClusterId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	placement, _, err := n.placementCache.Get(requestCtx, objectKind, request.GetObjectId(), "", nil)
	if err != nil {
		return nil, err
	}
	if placement.GetRuntimeId() != n.runtimeID || placement.GetClusterId() != n.clusterID {
		return nil, status.Error(codes.Aborted, "object is assigned to another runtime")
	}
	current := n.active.Load()
	if current == nil {
		return nil, status.Error(codes.Unavailable, "runtime has no active incarnation")
	}
	if err := current.RelocateObject(requestCtx, placement, targetClusterID); err != nil {
		return nil, err
	}
	return &nodev1.InternalRelocateResponse{}, nil
}

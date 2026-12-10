package node

import (
	"context"

	nodev1 "prototype/api/node/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// InternalInvoke enters the local runtime directly. The source node's
// placement lookup is authoritative, so this hop performs no second lookup.
func (n *Node) InternalInvoke(
	requestCtx context.Context,
	invokeRequest *nodev1.InternalInvokeRequest,
) (*nodev1.InternalInvokeResponse, error) {
	if invokeRequest == nil || invokeRequest.GetPlacement() == nil {
		return nil, status.Error(codes.InvalidArgument, "placement is absent")
	}
	placement := invokeRequest.GetPlacement()
	clusterID := placement.GetClusterId()
	if clusterID != n.clusterID {
		return nil, status.Error(codes.Aborted, "runtime belongs to another cluster")
	}
	return n.invokeThisIncarnation(requestCtx, invokeRequest)
}

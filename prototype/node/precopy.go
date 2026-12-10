package node

import (
	nodev1 "prototype/api/node/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (n *Node) InternalPrecopy(stream nodev1.NodeService_InternalPrecopyServer) error {
	current := n.active.Load()
	if current == nil {
		return status.Error(codes.Unavailable, "runtime has no active incarnation")
	}
	return current.HandlePrecopy(stream)
}

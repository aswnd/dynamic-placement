package node

import (
	"context"
	"encoding/hex"
	"time"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/eventlog"
	"prototype/internal/grpcidentity"
	"prototype/internal/retry"
	"prototype/internal/rpctrace"
	"prototype/internal/validation"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	invokeRetryInitialBackoff = 100 * time.Millisecond
	invokeRetryMaxBackoff     = time.Second
)

// Invoke handles client-facing gRPC invocations. The node determines the
// placement and keeps the origin cluster authoritative rather than accepting
// either value from the client.
func (n *Node) Invoke(
	requestCtx context.Context,
	request *nodev1.InvokeRequest,
) (*nodev1.InvokeResponse, error) {
	if request == nil {
		return nil, status.Error(codes.InvalidArgument, "request is absent")
	}

	objectKind, err := validation.ValidateObjectKind(request.GetObjectKind())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	method, err := validation.ValidateObjectMethod(request.GetMethod())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	placementHintClusterID := request.GetPlacementHintClusterId()
	if placementHintClusterID != "" {
		placementHintClusterID, err = validation.ValidateClusterID(placementHintClusterID)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
	}
	if length := len(request.GetRequestId()); length != 0 && length != 16 {
		return nil, status.Error(codes.InvalidArgument, "request_id must contain 16 bytes when set")
	}

	var rejectedPlacement *nodev1.Placement
	retryDelay := invokeRetryInitialBackoff
	retryWaited := false
	for {
		placement, _, err := n.placementCache.Get(
			requestCtx,
			objectKind,
			request.GetObjectId(),
			placementHintClusterID,
			request.GetRequestId(),
		)
		if err != nil {
			// Placement resolution cannot have executed object code. Its bounded
			// etcd lookup window may expire during a long relocation, so renew it
			// while the caller is still willing to wait.
			if status.Code(err) == codes.DeadlineExceeded && requestCtx.Err() == nil {
				continue
			}
			return nil, err
		}
		if rejectedPlacement != nil {
			if !samePlacement(rejectedPlacement, placement) {
				retryDelay = invokeRetryInitialBackoff
				rejectedPlacement = nil
				retryWaited = false
			} else if !retryWaited {
				if err := retry.Wait(requestCtx, retryDelay); err != nil {
					return nil, status.FromContextError(err).Err()
				}
				retryDelay = min(retryDelay*2, invokeRetryMaxBackoff)
				retryWaited = true
				// Resolve once more so a placement change during the wait is
				// observed before another request is sent.
				continue
			} else {
				rejectedPlacement = nil
				retryWaited = false
			}
		}
		invokeRequest := &nodev1.InternalInvokeRequest{
			Placement:       placement,
			Method:          method,
			Payload:         request.GetPayload(),
			OriginClusterId: n.clusterID,
			RequestId:       request.GetRequestId(),
		}
		var response *nodev1.InternalInvokeResponse
		if placement.GetRuntimeId() == n.runtimeID {
			response, err = n.invokeThisIncarnation(requestCtx, invokeRequest)
		} else {
			response, err = n.invokeOtherNode(requestCtx, placement.GetRuntimeAddress(), invokeRequest)
		}
		n.placementCache.RecordResponse(placement, err)
		if err == nil {
			return &nodev1.InvokeResponse{Payload: response.GetPayload()}, nil
		}

		// ABORTED is reserved by InternalInvoke for rejection before object
		// execution. Refresh placement and keep the request alive until it gets
		// a definitive result or its caller-supplied deadline expires.
		if status.Code(err) != codes.Aborted {
			return nil, err
		}
		rejectedPlacement = placement
		retryWaited = false
	}
}

func samePlacement(left, right *nodev1.Placement) bool {
	return left.GetRuntimeId() == right.GetRuntimeId() &&
		left.GetObjectEpoch() == right.GetObjectEpoch() &&
		left.GetLeaseId() == right.GetLeaseId()
}

func (n *Node) invokeOtherNode(
	requestCtx context.Context,
	nodeAddress string,
	request *nodev1.InternalInvokeRequest,
) (*nodev1.InternalInvokeResponse, error) {
	runtimeID := request.GetPlacement().GetRuntimeId()
	connection, err := n.connections.Get(
		nodeAddress,
		grpcidentity.Node(runtimeID),
	)
	if err != nil {
		// No RPC was sent, so refreshing placement cannot duplicate execution.
		return nil, status.Error(codes.Aborted, "connect to node before request admission")
	}

	client := nodev1.NewNodeServiceClient(connection)
	started := time.Now()
	if rpctrace.Enabled() {
		eventlog.Emit("rpc_forward", "phase", "start", "request_id", hex.EncodeToString(request.GetRequestId()), "target_runtime_id", runtimeID, "object_epoch", request.GetPlacement().GetObjectEpoch())
	}
	response, err := client.InternalInvoke(requestCtx, request)
	if rpctrace.Enabled() {
		eventlog.Emit("rpc_forward", "phase", "end", "request_id", hex.EncodeToString(request.GetRequestId()), "target_runtime_id", runtimeID, "duration_ns", time.Since(started).Nanoseconds(), "grpc_status", status.Code(err).String())
	}
	if grpcidentity.IsMismatch(err) {
		return nil, status.Error(codes.Aborted, "node endpoint identity mismatch")
	}
	return response, forwardingResult(requestCtx, err)
}

func forwardingResult(requestCtx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if requestCtx.Err() != nil {
		return status.FromContextError(requestCtx.Err()).Err()
	}
	switch status.Code(err) {
	case codes.Canceled, codes.DeadlineExceeded, codes.Unavailable:
		return status.Error(codes.Unknown, "forwarded invocation result is unknown")
	default:
		return err
	}
}

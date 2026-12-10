package incarnation

import (
	"context"
	"encoding/hex"
	"time"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/activationtypes"
	"prototype/internal/eventlog"
	"prototype/node/incarnation/relocationpolicy"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (r *Incarnation) Invoke(requestCtx context.Context, request *nodev1.InternalInvokeRequest) (response *nodev1.InternalInvokeResponse, err error) {
	placement := request.GetPlacement()
	if err := r.validatePlacement(placement); err != nil {
		return nil, err
	}

	lookupStarted := time.Now()
	activation, err := r.getOrCreateActivation(
		requestCtx,
		placement,
	)
	emitInvocationTiming("activation_lookup", request, time.Since(lookupStarted), err)
	if err != nil {
		return nil, err
	}

	// Wait until object is ready
	select {
	case <-activation.StartupDone():
		if activation.StartupError() != nil {
			return nil, invocationStartupError(activation.StartupError())
		}
		if r.checkFenced() {
			return nil, status.Error(codes.Aborted, "runtime was fenced before request admission")
		}
	case <-requestCtx.Done():
		return nil, status.FromContextError(requestCtx.Err()).Err()
	case <-r.Fenced():
		return nil, status.Error(codes.Aborted, "runtime was fenced before request admission")
	}

	// Enqueue the request at the object
	result := make(chan activationtypes.Response, 1)
	queued := activationtypes.Request{
		Context: requestCtx, Request: request, Response: result, EnqueueTime: time.Now(),
	}

	if err := activation.Enqueue(queued); err != nil {
		return nil, err
	}
	r.relocationPolicy.Record(r.fenceCtx, relocationpolicy.Observation{
		Key:             activationtypes.Key{Kind: placement.GetObjectKind(), ID: placement.GetObjectId()},
		ObjectEpoch:     placement.GetObjectEpoch(),
		OriginClusterID: request.GetOriginClusterId(),
	})

	select {
	case result := <-result:
		if result.Err != nil {
			return nil, result.Err
		}
		return result.Response, nil
	case <-requestCtx.Done():
		return nil, status.FromContextError(requestCtx.Err()).Err()
	case <-r.Fenced():
		select {
		case result := <-result:
			if result.Err != nil {
				return nil, result.Err
			}
			return result.Response, nil
		default:
			return nil, status.Error(codes.Unknown, "runtime was fenced after request admission")
		}
	case <-activation.Stopped():
		if r.checkFenced() {
			return nil, status.Error(codes.Unknown, "runtime was fenced after request admission")
		}
		select {
		case result := <-result:
			if result.Err != nil {
				return nil, result.Err
			}
			return result.Response, nil
		default:
			return nil, status.Error(codes.Unknown, "object is stopped")
		}
	}
}

func emitInvocationTiming(event string, request *nodev1.InternalInvokeRequest, duration time.Duration, err error) {
	placement := request.GetPlacement()
	attrs := []any{
		"request_id", hex.EncodeToString(request.GetRequestId()),
		"object_kind", placement.GetObjectKind(),
		"object_id", placement.GetObjectId(),
		"object_epoch", placement.GetObjectEpoch(),
		"duration_ns", duration.Nanoseconds(),
	}
	if err == nil {
		attrs = append(attrs, "outcome", "ok")
	} else {
		attrs = append(attrs, "outcome", "error", "error", err.Error())
	}
	eventlog.Emit(event, attrs...)
}

func invocationStartupError(err error) error {
	switch status.Code(err) {
	case codes.Canceled, codes.DeadlineExceeded, codes.Unavailable:
		return status.Error(codes.Aborted, "object startup stopped before request admission")
	default:
		return err
	}
}

func (r *Incarnation) validatePlacement(placement *nodev1.Placement) error {
	if placement == nil {
		return status.Error(codes.Aborted, "request has no placement")
	}
	if placement.GetRuntimeId() != r.runtimeID {
		return status.Error(codes.Aborted, "request was addressed to another runtime")
	}
	if placement.GetObjectEpoch() == 0 {
		return status.Error(codes.Aborted, "request has an invalid object epoch")
	}
	recoverySourceObjectEpoch := placement.GetRecoverySourceObjectEpoch()
	recoverySourceClusterID := placement.GetRecoverySourceClusterId()
	if (recoverySourceObjectEpoch == 0) != (recoverySourceClusterID == "") ||
		recoverySourceObjectEpoch >= placement.GetObjectEpoch() {
		return status.Error(codes.Aborted, "request has an invalid recovery source")
	}
	leaseMatches, runtimeFenced := r.checkLease(placement.GetLeaseId())
	if runtimeFenced {
		return status.Error(codes.Aborted, "runtime was fenced before request admission")
	}
	if !leaseMatches {
		return status.Error(codes.Aborted, "request lease does not match this runtime incarnation")
	}
	return nil
}

package activation

import (
	"encoding/hex"
	"strconv"
	"time"

	"prototype/internal/activationtypes"
	"prototype/internal/eventlog"
)

func (o *Activation) recoveryEventAttrs(stage string) []any {
	return []any{
		"recovery_id", eventlog.RecoveryID(o.placement.GetObjectKind(), o.placement.GetObjectId(), o.placement.GetObjectEpoch()),
		"object_kind", o.placement.GetObjectKind(),
		"object_id", o.placement.GetObjectId(),
		"source_object_epoch", o.placement.GetRecoverySourceObjectEpoch(),
		"source_cluster_id", o.placement.GetRecoverySourceClusterId(),
		"target_object_epoch", o.placement.GetObjectEpoch(),
		"target_runtime_id", o.placement.GetRuntimeId(),
		"target_cluster_id", o.placement.GetClusterId(),
		"serving_lease_id", o.placement.GetLeaseId(),
		"incarnation_id", o.placement.GetRuntimeId() + ":" + strconv.FormatInt(o.placement.GetLeaseId(), 10),
		"activation_generation", o.activationGeneration,
		"stage", stage,
	}
}

func (o *Activation) startRecoveryEvent(event, stage string) *eventlog.TimedEvent {
	return eventlog.StartTimed(event, o.recoveryEventAttrs(stage)...)
}

func (o *Activation) startExecutionEvent(request activationtypes.Request) *eventlog.TimedEvent {
	executionID, _ := eventlog.NewID()
	return eventlog.StartTimed("object_execution",
		"execution_id", executionID,
		"request_id", hex.EncodeToString(request.Request.GetRequestId()),
		"object_kind", o.placement.GetObjectKind(),
		"object_id", o.placement.GetObjectId(),
		"object_epoch", o.placement.GetObjectEpoch(),
		"serving_runtime_id", o.placement.GetRuntimeId(),
		"serving_cluster_id", o.placement.GetClusterId(),
		"serving_lease_id", o.placement.GetLeaseId(),
		"incarnation_id", o.placement.GetRuntimeId()+":"+strconv.FormatInt(o.placement.GetLeaseId(), 10),
		"activation_generation", o.activationGeneration,
		"method", request.Request.GetMethod(),
	)
}

func (o *Activation) recordQueueWait(event string, request activationtypes.Request, started time.Time) {
	if started.IsZero() {
		return
	}
	eventlog.Emit(event,
		"request_id", hex.EncodeToString(request.Request.GetRequestId()),
		"object_kind", o.placement.GetObjectKind(),
		"object_id", o.placement.GetObjectId(),
		"object_epoch", o.placement.GetObjectEpoch(),
		"activation_generation", o.activationGeneration,
		"duration_ns", time.Since(started).Nanoseconds(),
		"outcome", "ok",
	)
}

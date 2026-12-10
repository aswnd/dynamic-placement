package activation

import (
	"context"
	"strconv"
	"sync"
	"time"

	"prototype/internal/eventlog"
	"prototype/internal/failpoint"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (o *Activation) Run() {
	defer func() {
		o.stopServing()
		close(o.done)
		o.remove(o.key, o.activationGeneration)
	}()

	startupStarted := time.Now()
	startupErr := o.start()
	if startupErr == nil {
		startupMode := o.startupMode()
		if startupMode == "recovery" || startupMode == "prepared_relocation" {
			o.hitFailpoint(failpoint.FailoverAfterTargetActive, "startup_mode", startupMode)
		}
		startupErr = o.publishActivationReady(o.admissionCtx)
	}
	if startupErr == nil {
		startupMode := o.startupMode()
		eventlog.Emit("activation_ready",
			"recovery_id", eventlog.RecoveryID(o.placement.GetObjectKind(), o.placement.GetObjectId(), o.placement.GetObjectEpoch()),
			"object_kind", o.placement.GetObjectKind(),
			"object_id", o.placement.GetObjectId(),
			"target_object_epoch", o.placement.GetObjectEpoch(),
			"target_runtime_id", o.placement.GetRuntimeId(),
			"target_cluster_id", o.placement.GetClusterId(),
			"serving_lease_id", o.placement.GetLeaseId(),
			"incarnation_id", o.placement.GetRuntimeId()+":"+strconv.FormatInt(o.placement.GetLeaseId(), 10),
			"source_object_epoch", o.placement.GetRecoverySourceObjectEpoch(),
			"source_cluster_id", o.placement.GetRecoverySourceClusterId(),
			"activation_generation", o.activationGeneration,
			"startup_mode", startupMode,
			"outcome", "ok",
			"duration_ns", time.Since(startupStarted).Nanoseconds(),
		)
	}
	o.completeStartup(startupErr)
	if startupErr != nil {
		// A terminal durability initialization result cannot recover while this
		// lease keeps the failed placement alive. Fencing the runtime lets a
		// node abandon the recovering epoch and assign another runtime. Transient
		// failures remain local and can be retried by a later activation.
		switch status.Code(startupErr) {
		case codes.Aborted, codes.DataLoss, codes.Internal:
			o.fence()
		}
		return
	}

	var workers sync.WaitGroup
	var uploadDrained bool
	checkpointCtx, stopCheckpoint := context.WithCancel(o.servingCtx)
	checkpointDone := make(chan struct{})
	go func() {
		defer close(checkpointDone)
		o.runCheckpointWorker(checkpointCtx, checkpointScanInterval)
	}()
	workers.Add(3)
	go func() {
		defer workers.Done()
		defer close(o.inputWorkerDone)
		o.runInputWorker()
	}()
	go func() {
		defer workers.Done()
		defer close(o.outputWorkerDone)
		o.runOutputWorker()
	}()
	go func() {
		defer workers.Done()
		uploadDrained = o.runUploadWorker(uploadBatchDelay)
	}()
	workers.Wait()
	operationID := o.currentRelocationOperationID()
	if operationID == "" {
		stopCheckpoint()
		<-checkpointDone
	} else {
		checkpointShutdown := eventlog.StartTimed("activation_drain",
			"operation_id", operationID,
			"object_kind", o.key.Kind,
			"object_id", o.key.ID,
			"object_epoch", o.placement.GetObjectEpoch(),
			"stage", "checkpoint_shutdown",
		)
		stopCheckpoint()
		<-checkpointDone
		checkpointShutdown.End(nil)
	}
	o.drainSucceeded = uploadDrained && o.servingCtx.Err() == nil && o.fenceCtx.Err() == nil
}

func (o *Activation) start() (err error) {
	// Admission is also the startup lifetime: graceful shutdown cancels startup,
	// while the parent serving context makes a runtime fence an immediate stop.
	startupCtx := o.admissionCtx

	if o.fenceCtx.Err() != nil {
		return status.Error(codes.Aborted, "runtime was fenced before request admission")
	}

	stage := o.startStartupStage("prepare_storage")
	if err = o.prepareStorage(startupCtx); err != nil {
		stage.End(err)
		return err
	}
	stage.End(nil)
	if startupCtx.Err() != nil {
		return status.FromContextError(startupCtx.Err()).Err()
	}
	stage = o.startStartupStage("create_object")
	if err = o.createObject(); err != nil {
		stage.End(err)
		return err
	}
	stage.End(nil)
	if startupCtx.Err() != nil {
		return status.FromContextError(startupCtx.Err()).Err()
	}
	stage = o.startStartupStage("initialize_object")
	if err = o.initializeObject(startupCtx); err != nil {
		stage.End(err)
		return err
	}
	stage.End(nil)
	if startupCtx.Err() != nil {
		return status.FromContextError(startupCtx.Err()).Err()
	}
	if o.fenceCtx.Err() != nil {
		return status.Error(codes.Aborted, "runtime was fenced before request admission")
	}
	return nil
}

func (o *Activation) startupMode() string {
	if o.prepared != nil {
		return "prepared_relocation"
	}
	if o.placement.GetRecoverySourceObjectEpoch() != 0 {
		return "recovery"
	}
	if o.placement.GetObjectEpoch() == 1 {
		return "creation"
	}
	return "existing_epoch"
}

func (o *Activation) startStartupStage(stage string) *eventlog.TimedEvent {
	return eventlog.StartTimed("activation_startup",
		"recovery_id", eventlog.RecoveryID(o.placement.GetObjectKind(), o.placement.GetObjectId(), o.placement.GetObjectEpoch()),
		"object_kind", o.placement.GetObjectKind(),
		"object_id", o.placement.GetObjectId(),
		"object_epoch", o.placement.GetObjectEpoch(),
		"activation_generation", o.activationGeneration,
		"startup_mode", o.startupMode(),
		"stage", stage,
	)
}

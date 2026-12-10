package incarnation

import (
	"context"
	"log"
	"time"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/activationtypes"
	"prototype/internal/eventlog"
	"prototype/internal/failpoint"
	"prototype/internal/retry"
	"prototype/node/incarnation/activation"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	relocationRetryInitialBackoff = 100 * time.Millisecond
	relocationRetryMaxBackoff     = time.Second
	relocationNotificationTimeout = 10 * time.Second
)

// RelocateObject moves an object owned by this runtime incarnation to the
// requested cluster.
func (r *Incarnation) RelocateObject(
	requestCtx context.Context,
	placement *nodev1.Placement,
	targetClusterID string,
) error {
	return r.relocateObject(requestCtx, placement, targetClusterID, "")
}

func (r *Incarnation) relocateObject(
	requestCtx context.Context,
	placement *nodev1.Placement,
	targetClusterID string,
	recommendationID string,
) (err error) {
	relocationID, idErr := eventlog.NewID()
	if idErr != nil {
		return status.Error(codes.Internal, "create relocation ID")
	}
	operation := eventlog.StartOperation(
		"relocation_stage",
		relocationID,
		"recommendation_id", recommendationID,
		"mode", string(r.relocationMode),
		"object_kind", placement.GetObjectKind(),
		"object_id", placement.GetObjectId(),
		"source_runtime_id", placement.GetRuntimeId(),
		"source_cluster_id", placement.GetClusterId(),
		"source_epoch", placement.GetObjectEpoch(),
		"requested_target_cluster_id", targetClusterID,
	)
	defer func() { operation.End(err) }()

	// Release modes use this lookup only as an availability preflight. They
	// select again from the current runtime set at commit; pre-copy pins this
	// exact incarnation because it prepares state there before cutover.
	selectionRole := "availability_preflight"
	if r.relocationMode == RelocationModePrecopy {
		selectionRole = "pinned_target"
	}
	var initialCandidate *nodev1.Placement
	selectStage := operation.StartStage("select_target", "selection_role", selectionRole)
	if err = retryRelocation(requestCtx, func() error {
		var selectErr error
		initialCandidate, selectErr = r.selectRelocationTarget(requestCtx, placement, targetClusterID)
		return selectErr
	}); err != nil {
		selectStage.End(err)
		return err
	}
	if initialCandidate == nil {
		err = status.Error(codes.Unavailable, "target cluster has no runtime accepting relocated placements")
		selectStage.End(err)
		return err
	}
	selectStage.End(nil,
		// Keep target_* backward-compatible on the established select_target
		// stage; candidate_* and selection_role clarify the release-mode meaning.
		"target_runtime_id", initialCandidate.GetRuntimeId(),
		"target_cluster_id", initialCandidate.GetClusterId(),
		"target_epoch", initialCandidate.GetObjectEpoch(),
		"candidate_runtime_id", initialCandidate.GetRuntimeId(),
		"candidate_cluster_id", initialCandidate.GetClusterId(),
		"candidate_epoch", initialCandidate.GetObjectEpoch(),
	)
	if r.relocationMode == RelocationModePrecopy {
		operation.With(
			"target_runtime_id", initialCandidate.GetRuntimeId(),
			"target_cluster_id", initialCandidate.GetClusterId(),
			"target_epoch", initialCandidate.GetObjectEpoch(),
		)
	}

	reserveStage := operation.StartStage("reserve_source")
	object, err := r.reserveRelocation(requestCtx, placement)
	reserveStage.End(err)
	if err != nil {
		return err
	}
	r.hitFailpoint(failpoint.RelocationAfterReserve, placement,
		"target_cluster_id", targetClusterID)
	etcdDraining := false
	defer func() {
		if err != nil {
			if etcdDraining {
				recoveryErr := r.restartDrainingObject(placement, object, operation)
				if recoveryErr != nil {
					log.Printf("restart object after failed relocation for %s/%d epoch %d: %v",
						placement.GetObjectKind(), placement.GetObjectId(), placement.GetObjectEpoch(), recoveryErr)
					if terminalRelocationRecoveryError(recoveryErr) {
						r.Fence()
					}
				}
			} else {
				r.cancelRelocation(placement)
			}
		}
	}()

	if r.relocationMode == RelocationModePrecopy {
		err = r.relocatePrecopy(r.fenceCtx, placement, targetClusterID, initialCandidate, object, operation, &etcdDraining)
		return err
	}
	err = r.relocateReleaseThenAssign(
		r.fenceCtx,
		placement,
		targetClusterID,
		object,
		r.relocationMode == RelocationModeReleaseThenAssignEager,
		operation,
		&etcdDraining,
	)
	return err
}

// restartDrainingObject preserves the linear per-object epoch lifecycle after
// relocation has published its irreversible draining boundary. It completes
// the stopped source epoch and assigns its successor to this same runtime
// incarnation instead of fencing unrelated activations. If recovery cannot
// safely complete, the object remains draining and unavailable; its source
// epoch is never reopened.
func (r *Incarnation) restartDrainingObject(
	source *nodev1.Placement,
	object *activation.Activation,
	operation *eventlog.Operation,
) (err error) {
	stage := operation.StartStage("restart_object")
	defer func() { stage.End(err) }()

	object.ShutdownGracefully()
	if err = object.WaitForDrain(r.fenceCtx, operation); err != nil {
		return err
	}

	var finalSequence uint64
	err = retryRelocation(r.fenceCtx, func() error {
		var sealErr error
		finalSequence, sealErr = object.Seal(r.fenceCtx)
		return sealErr
	})
	if err != nil {
		return err
	}
	if !object.FullyUploadedThrough(finalSequence) {
		return status.Error(codes.DataLoss, "draining source epoch is not fully uploaded to Garage")
	}

	target := r.localRelocationSuccessor(source)
	var committed *nodev1.Placement
	err = retryRelocation(r.fenceCtx, func() error {
		var commitErr error
		committed, commitErr = r.completeRelocation(
			r.fenceCtx,
			source,
			source.GetClusterId(),
			target,
			finalSequence,
		)
		return commitErr
	})
	if err != nil {
		return err
	}

	r.finishCommittedRelocation(r.fenceCtx, source, committed, false, operation)
	return nil
}

func (r *Incarnation) localRelocationSuccessor(source *nodev1.Placement) *nodev1.Placement {
	return &nodev1.Placement{
		RuntimeId:                 r.runtimeID,
		ObjectEpoch:               source.GetObjectEpoch() + 1,
		LeaseId:                   source.GetLeaseId(),
		ClusterId:                 r.clusterID,
		RuntimeAddress:            r.runtimeAddress,
		RecoverySourceObjectEpoch: source.GetObjectEpoch(),
		RecoverySourceClusterId:   source.GetClusterId(),
		ObjectKind:                source.GetObjectKind(),
		ObjectId:                  source.GetObjectId(),
	}
}

func (r *Incarnation) relocatePrecopy(
	ctx context.Context,
	source *nodev1.Placement,
	targetClusterID string,
	target *nodev1.Placement,
	object *activation.Activation,
	operation *eventlog.Operation,
	etcdDraining *bool,
) error {
	return object.Relocate(ctx, activation.RelocationConfig{
		Target:    target,
		Operation: operation,
		MarkDraining: func(ctx context.Context) error {
			attempts := 0
			stage := operation.StartStage("mark_draining_etcd")
			err := retryRelocation(ctx, func() error {
				attempts++
				return r.markDraining(ctx, source)
			})
			stage.End(err, "attempts", attempts)
			if err != nil {
				return err
			}
			*etcdDraining = true
			stage = operation.StartStage("fence_admission")
			err = r.startRelocationDrain(source, object)
			stage.End(err)
			return err
		},
		Commit: func(ctx context.Context, finalSequence uint64, prepared *nodev1.Placement) (*nodev1.Placement, error) {
			var committed *nodev1.Placement
			err := retryRelocation(ctx, func() error {
				var completeErr error
				committed, completeErr = r.completeRelocation(ctx, source, targetClusterID, prepared, finalSequence)
				return completeErr
			})
			return committed, err
		},
		Committed: func(ctx context.Context, committed *nodev1.Placement, downtime *eventlog.Stage, finalSequence uint64) {
			r.observeRelocationReady(committed, downtime, finalSequence)
			r.finishCommittedRelocation(ctx, source, committed, false, operation)
		},
	})
}

func (r *Incarnation) relocateReleaseThenAssign(
	ctx context.Context,
	source *nodev1.Placement,
	targetClusterID string,
	object *activation.Activation,
	eager bool,
	operation *eventlog.Operation,
	etcdDraining *bool,
) (err error) {
	downtime := operation.StartStage("downtime")
	cutover := operation.StartStage("cutover")
	downtimeEnded := false
	cutoverEnded := false
	defer func() {
		if !downtimeEnded {
			downtime.End(err)
		}
		if !cutoverEnded {
			cutover.End(err)
		}
	}()

	stage := operation.StartStage("mark_draining")
	etcdStage := operation.StartStage("mark_draining_etcd")
	attempts := 0
	err = retryRelocation(ctx, func() error {
		attempts++
		return r.markDraining(ctx, source)
	})
	etcdStage.End(err, "attempts", attempts)
	stage.End(err)
	if err != nil {
		return err
	}
	*etcdDraining = true
	stage = operation.StartStage("fence_admission")
	err = r.startRelocationDrain(source, object)
	stage.End(err)
	if err != nil {
		return err
	}
	r.hitFailpoint(failpoint.RelocationAfterMarkDraining, source,
		"target_cluster_id", targetClusterID)
	stage = operation.StartStage("drain")
	err = object.WaitForDrain(ctx, operation)
	stage.End(err)
	if err != nil {
		return err
	}
	r.hitFailpoint(failpoint.RelocationAfterDrain, source,
		"target_cluster_id", targetClusterID)
	var finalSequence uint64
	stage = operation.StartStage("seal")
	err = retryRelocation(ctx, func() error {
		var sealErr error
		finalSequence, sealErr = object.Seal(ctx)
		return sealErr
	})
	stage.End(err, "final_sequence", finalSequence)
	if err != nil {
		return err
	}
	r.hitFailpoint(failpoint.RelocationAfterSeal, source,
		"target_cluster_id", targetClusterID, "final_sequence", finalSequence)
	var committed *nodev1.Placement
	stage = operation.StartStage("commit")
	err = retryRelocation(ctx, func() error {
		var completeErr error
		committed, completeErr = r.completeRelocation(ctx, source, targetClusterID, nil, finalSequence)
		return completeErr
	})
	if err == nil {
		operation.With(
			"target_runtime_id", committed.GetRuntimeId(),
			"target_cluster_id", committed.GetClusterId(),
			"target_epoch", committed.GetObjectEpoch(),
		)
	}
	stage.End(err, "final_sequence", finalSequence)
	if err != nil {
		return err
	}
	r.hitFailpoint(failpoint.RelocationAfterCommit, source,
		"target_cluster_id", targetClusterID, "target_runtime_id", committed.GetRuntimeId(),
		"target_object_epoch", committed.GetObjectEpoch(), "final_sequence", finalSequence)
	cutover.End(nil,
		"final_sequence", finalSequence,
		"committed_target_runtime_id", committed.GetRuntimeId(),
		"committed_target_cluster_id", committed.GetClusterId(),
		"committed_target_epoch", committed.GetObjectEpoch(),
	)
	cutoverEnded = true
	r.observeRelocationReady(committed, downtime, finalSequence)
	downtimeEnded = true
	r.finishCommittedRelocation(ctx, source, committed, eager, operation)
	return nil
}

func (r *Incarnation) finishCommittedRelocation(
	ctx context.Context,
	source, committed *nodev1.Placement,
	eager bool,
	operation *eventlog.Operation,
) {
	stage := operation.StartStage("source_finalize")
	r.finishRelocation(source)
	r.completeRelocationDistribution(ctx, source, committed)
	stage.End(nil)
	if committed.GetRuntimeId() == source.GetRuntimeId() &&
		committed.GetLeaseId() == source.GetLeaseId() {
		stage = operation.StartStage("prepare_target", "local_fallback", true)
		prepareErr := r.PrepareActivation(ctx, committed)
		stage.End(prepareErr)
		if prepareErr != nil {
			log.Printf("prepare local relocation fallback for %s/%d epoch %d: %v",
				source.GetObjectKind(), source.GetObjectId(), committed.GetObjectEpoch(), prepareErr)
		}
		return
	}
	if !eager {
		return
	}
	notifyCtx, cancelNotify := context.WithTimeout(ctx, relocationNotificationTimeout)
	defer cancelNotify()
	stage = operation.StartStage("prepare_target", "local_fallback", false)
	var notifyErr error
	if r.activationDependencies.Failpoints.Trigger(failpoint.RelocationNotifyFailure,
		"object_kind", committed.GetObjectKind(),
		"object_id", committed.GetObjectId(),
		"object_epoch", committed.GetObjectEpoch(),
		"source_runtime_id", source.GetRuntimeId(),
		"source_lease_id", source.GetLeaseId(),
		"target_runtime_id", committed.GetRuntimeId(),
		"target_cluster_id", committed.GetClusterId(),
		"target_lease_id", committed.GetLeaseId(),
	) {
		notifyErr = status.Error(codes.Unavailable, "injected relocation notification failure")
	} else {
		notifyErr = retryRelocation(notifyCtx, func() error {
			return r.notifyPrepareActivation(notifyCtx, committed)
		})
	}
	stage.End(notifyErr)
	if notifyErr != nil {
		// The etcd cutover is already committed. A failed eager notification
		// cannot invalidate it; the first invocation still starts recovery.
		log.Printf("notify relocation target to prepare activation: %v", notifyErr)
	}
}

// reserveRelocation serializes relocation control for one object without
// stopping request admission. Admission remains open until etcd publishes the
// draining placement and startRelocationDrain establishes the local boundary.
func (r *Incarnation) reserveRelocation(
	requestCtx context.Context,
	placement *nodev1.Placement,
) (*activation.Activation, error) {
	if placement == nil || placement.GetRuntimeId() != r.runtimeID {
		return nil, status.Error(codes.Aborted, "relocation was addressed to another runtime")
	}
	leaseMatches, runtimeFenced := r.checkLease(placement.GetLeaseId())
	if runtimeFenced {
		return nil, status.Error(codes.FailedPrecondition, "runtime is fenced")
	}
	if !leaseMatches {
		return nil, status.Error(codes.Aborted, "relocation lease does not match this runtime incarnation")
	}

	object, err := r.getOrCreateActivation(requestCtx, placement)
	if err != nil {
		return nil, err
	}
	select {
	case <-object.StartupDone():
		if err := object.StartupError(); err != nil {
			return nil, err
		}
	case <-requestCtx.Done():
		return nil, status.FromContextError(requestCtx.Err()).Err()
	case <-r.Fenced():
		return nil, status.Error(codes.FailedPrecondition, "runtime is fenced")
	}

	key := activationtypes.Key{Kind: placement.GetObjectKind(), ID: placement.GetObjectId()}
	r.activationsMu.Lock()
	state := r.activations[key]
	if state == nil || state.activation != object || state.placement == nil ||
		!placementsMatchOwnership(state.placement, placement) {
		r.activationsMu.Unlock()
		return nil, status.Error(codes.Aborted, "object activation changed before relocation")
	}
	if state.relocating || state.draining {
		r.activationsMu.Unlock()
		return nil, status.Error(codes.Aborted, "object relocation is already in progress")
	}
	state.relocating = true
	r.activationsMu.Unlock()

	return object, nil
}

// startRelocationDrain establishes the local admission boundary after etcd has
// published the draining placement. Requests admitted before this boundary are
// included in the drain; stale requests arriving afterward are rejected.
func (r *Incarnation) startRelocationDrain(
	source *nodev1.Placement,
	object *activation.Activation,
) error {
	key := activationtypes.Key{Kind: source.GetObjectKind(), ID: source.GetObjectId()}
	r.activationsMu.Lock()
	state := r.activations[key]
	if state == nil || state.activation != object || state.placement == nil ||
		!placementsMatchOwnership(state.placement, source) || !state.relocating {
		r.activationsMu.Unlock()
		return status.Error(codes.FailedPrecondition, "reserved relocation changed before draining")
	}
	state.fenceBefore = max(state.fenceBefore, source.GetObjectEpoch()+1)
	state.draining = true
	r.activationsMu.Unlock()

	object.ShutdownGracefully()
	return nil
}

// cancelRelocation releases a reservation that failed before etcd published a
// draining placement. It must not reopen admission after draining has begun.
func (r *Incarnation) cancelRelocation(source *nodev1.Placement) {
	key := activationtypes.Key{Kind: source.GetObjectKind(), ID: source.GetObjectId()}
	r.activationsMu.Lock()
	defer r.activationsMu.Unlock()

	state := r.activations[key]
	if state != nil && state.placement != nil && !state.draining &&
		placementsMatchOwnership(state.placement, source) {
		state.relocating = false
	}
}

// finishRelocation retires the local source placement after etcd has
// atomically published its successor. The advanced epoch fence remains so a
// stale source request cannot recreate the old activation, while clearing the
// placement allows this runtime to accept a future epoch of the object.
func (r *Incarnation) finishRelocation(source *nodev1.Placement) {
	key := activationtypes.Key{Kind: source.GetObjectKind(), ID: source.GetObjectId()}
	r.activationsMu.Lock()
	defer r.activationsMu.Unlock()

	state := r.activations[key]
	if state == nil || state.placement == nil || !placementsMatchOwnership(state.placement, source) {
		return
	}
	state.fenceBefore = max(state.fenceBefore, source.GetObjectEpoch()+1)
	state.placement = nil
	state.relocating = false
	state.draining = false
}

func (r *Incarnation) completeRelocationDistribution(
	ctx context.Context,
	source, target *nodev1.Placement,
) {
	key := activationtypes.Key{Kind: source.GetObjectKind(), ID: source.GetObjectId()}
	if target.GetRuntimeId() == r.runtimeID && target.GetLeaseId() == source.GetLeaseId() {
		r.relocationPolicy.AdvanceEpoch(ctx, key, source.GetObjectEpoch(), target.GetObjectEpoch())
		return
	}
	r.relocationPolicy.Release(ctx, key, source.GetObjectEpoch())
}

func retryRelocation(ctx context.Context, operation func() error) error {
	return retry.Do(ctx, retry.Backoff{
		Initial: relocationRetryInitialBackoff,
		Maximum: relocationRetryMaxBackoff,
	}, retryableRelocationError, operation)
}

func retryableRelocationError(err error) bool {
	code := status.Code(err)
	return code == codes.Unavailable || code == codes.DeadlineExceeded
}

func terminalRelocationRecoveryError(err error) bool {
	return status.Code(err) != codes.Canceled && !retryableRelocationError(err)
}

package incarnation

import (
	"context"
	"errors"
	"math"
	"strings"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/etcdmodel"
	"prototype/node/placementpolicy"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (r *Incarnation) selectRelocationTarget(
	ctx context.Context,
	source *nodev1.Placement,
	targetClusterID string,
) (*nodev1.Placement, error) {
	if source.GetObjectEpoch() >= uint64(math.MaxInt64)-1 {
		return nil, status.Error(codes.ResourceExhausted, "object epoch exhausted")
	}
	response, err := r.etcd.Get(ctx, etcdmodel.RuntimePrefix(), clientv3.WithPrefix())
	if err != nil {
		return nil, relocationEtcdError(ctx, "read relocation targets from etcd")
	}
	runtimeKV, err := placementpolicy.SelectRelocationRuntime(
		targetClusterID,
		etcdmodel.RuntimeKey(source.GetClusterId(), source.GetRuntimeId()),
		response.Kvs,
	)
	if errors.Is(err, placementpolicy.ErrNoEligibleRuntimes) {
		return nil, nil
	}
	if err != nil {
		return nil, status.Error(codes.Internal, "relocation placement policy failed")
	}
	runtime, err := etcdmodel.DecodeRuntimeRecord(runtimeKV.Value)
	if err != nil || runtime.PlacementDisabled || runtime.ClusterID != targetClusterID {
		return nil, status.Error(codes.Internal, "selected relocation runtime is invalid")
	}
	runtimeID := strings.TrimPrefix(string(runtimeKV.Key), etcdmodel.RuntimeClusterPrefix(runtime.ClusterID))
	if runtimeID == string(runtimeKV.Key) || runtimeID == "" || strings.Contains(runtimeID, "/") {
		return nil, status.Error(codes.Internal, "selected relocation runtime key is invalid")
	}
	return &nodev1.Placement{
		RuntimeId:                 runtimeID,
		ObjectEpoch:               source.GetObjectEpoch() + 1,
		LeaseId:                   runtimeKV.Lease,
		ClusterId:                 runtime.ClusterID,
		RuntimeAddress:            runtime.RuntimeAddress,
		RecoverySourceObjectEpoch: source.GetObjectEpoch(),
		RecoverySourceClusterId:   source.GetClusterId(),
		ObjectKind:                source.GetObjectKind(),
		ObjectId:                  source.GetObjectId(),
	}, nil
}

// markDraining changes only the routing state of an exact live placement. Its
// object epoch remains active until completeRelocation atomically seals it and
// publishes the successor.
func (r *Incarnation) markDraining(ctx context.Context, source *nodev1.Placement) error {
	placementKey := etcdmodel.PlacementKey(source.GetObjectKind(), source.GetObjectId())
	epochKey := etcdmodel.ObjectEpochKey(source.GetObjectKind(), source.GetObjectId(), source.GetObjectEpoch())
	activePlacement, err := etcdmodel.EncodePlacementRecord(etcdmodel.PlacementRecord{
		RuntimeID:   source.GetRuntimeId(),
		ClusterID:   source.GetClusterId(),
		ObjectEpoch: source.GetObjectEpoch(),
	})
	if err != nil {
		return status.Error(codes.Internal, "encode active relocation placement")
	}
	drainingPlacement, err := etcdmodel.EncodePlacementRecord(etcdmodel.PlacementRecord{
		RuntimeID:   source.GetRuntimeId(),
		ClusterID:   source.GetClusterId(),
		ObjectEpoch: source.GetObjectEpoch(),
		Draining:    true,
	})
	if err != nil {
		return status.Error(codes.Internal, "encode draining placement")
	}
	activeEpoch, err := etcdmodel.EncodeObjectEpochRecord(etcdmodel.ObjectEpochRecord{
		RuntimeID:                 source.GetRuntimeId(),
		RuntimeLeaseID:            source.GetLeaseId(),
		ClusterID:                 source.GetClusterId(),
		RecoverySourceObjectEpoch: source.GetRecoverySourceObjectEpoch(),
		RecoverySourceClusterID:   source.GetRecoverySourceClusterId(),
		State:                     etcdmodel.ObjectEpochStateActive,
	})
	if err != nil {
		return status.Error(codes.Internal, "encode active relocation source epoch")
	}
	for {
		transaction, err := r.etcd.Txn(ctx).If(
			clientv3.Compare(clientv3.Value(placementKey), "=", activePlacement),
			clientv3.Compare(clientv3.LeaseValue(placementKey), "=", source.GetLeaseId()),
			clientv3.Compare(clientv3.Value(epochKey), "=", activeEpoch),
			clientv3.Compare(clientv3.LeaseValue(epochKey), "=", 0),
		).Then(
			clientv3.OpPut(placementKey, drainingPlacement, clientv3.WithLease(clientv3.LeaseID(source.GetLeaseId()))),
		).Else(
			clientv3.OpGet(placementKey),
			clientv3.OpGet(epochKey),
		).Commit()
		if err != nil {
			return relocationEtcdError(ctx, "mark placement draining in etcd")
		}
		if transaction.Succeeded {
			return nil
		}
		placements := transaction.Responses[0].GetResponseRange().Kvs
		epochs := transaction.Responses[1].GetResponseRange().Kvs
		if len(placements) != 1 || len(epochs) != 1 {
			return status.Error(codes.FailedPrecondition, "relocation source is no longer live")
		}
		placementKV := placements[0]
		record, err := etcdmodel.DecodePlacementRecord(placementKV)
		if err != nil {
			return status.Error(codes.Internal, "relocation placement is invalid")
		}
		if !placementMatches(record, placementKV.Lease, source) {
			return status.Error(codes.Aborted, "relocation placement changed")
		}
		if record.Draining {
			return nil
		}
		epochKV := epochs[0]
		epoch, err := etcdmodel.DecodeObjectEpochRecord(epochKV)
		if err != nil {
			return status.Error(codes.Internal, "relocation source epoch is invalid")
		}
		if epoch.State != etcdmodel.ObjectEpochStateActive ||
			epoch.RuntimeID != source.GetRuntimeId() ||
			epoch.RuntimeLeaseID != source.GetLeaseId() ||
			epoch.ClusterID != source.GetClusterId() {
			return status.Error(codes.FailedPrecondition, "relocation source epoch is not active")
		}

		// Records written by this version match the value comparisons above and
		// complete in one transaction. Keep revision-based compatibility for
		// semantically equivalent records produced with different JSON encoding.
		transaction, err = r.etcd.Txn(ctx).If(
			clientv3.Compare(clientv3.ModRevision(placementKey), "=", placementKV.ModRevision),
			clientv3.Compare(clientv3.LeaseValue(placementKey), "=", placementKV.Lease),
			clientv3.Compare(clientv3.ModRevision(epochKey), "=", epochKV.ModRevision),
		).Then(
			clientv3.OpPut(placementKey, drainingPlacement, clientv3.WithLease(clientv3.LeaseID(placementKV.Lease))),
		).Commit()
		if err != nil {
			return relocationEtcdError(ctx, "mark placement draining in etcd")
		}
		if transaction.Succeeded {
			return nil
		}
	}
}

// completeRelocation atomically assigns the successor. Pre-copy supplies its
// exact prepared target; release-then-assign selects a live target from the
// requested cluster at commit time. Both fall back to the source if necessary.
func (r *Incarnation) completeRelocation(
	ctx context.Context,
	source *nodev1.Placement,
	targetClusterID string,
	preparedTarget *nodev1.Placement,
	finalSequence uint64,
) (*nodev1.Placement, error) {
	objectKind := source.GetObjectKind()
	objectID := source.GetObjectId()
	sourceEpoch := source.GetObjectEpoch()
	if sourceEpoch >= uint64(math.MaxInt64)-1 {
		return nil, status.Error(codes.ResourceExhausted, "object epoch exhausted")
	}
	targetEpoch := sourceEpoch + 1
	objectKey := etcdmodel.ObjectKey(objectKind, objectID)
	sourceEpochKey := etcdmodel.ObjectEpochKey(objectKind, objectID, sourceEpoch)
	targetEpochKey := etcdmodel.ObjectEpochKey(objectKind, objectID, targetEpoch)
	placementKey := etcdmodel.PlacementKey(objectKind, objectID)
	sourceRuntimeKey := etcdmodel.RuntimeKey(source.GetClusterId(), source.GetRuntimeId())

	var objects, sources, targets, placements, runtimes []*mvccpb.KeyValue
	haveState := false
	if preparedTarget != nil {
		// Pre-copy already selected and validated an exact target incarnation.
		// Compare that known state directly so the usual cutover needs one etcd
		// transaction; the Else reads retain retry and fallback behavior.
		expectedObject := etcdmodel.ObjectRecord{
			CurrentObjectEpoch:         sourceEpoch,
			LatestActivatedObjectEpoch: sourceEpoch,
		}
		expectedSource := etcdmodel.ObjectEpochRecord{
			RuntimeID:                 source.GetRuntimeId(),
			RuntimeLeaseID:            source.GetLeaseId(),
			ClusterID:                 source.GetClusterId(),
			RecoverySourceObjectEpoch: source.GetRecoverySourceObjectEpoch(),
			RecoverySourceClusterID:   source.GetRecoverySourceClusterId(),
			State:                     etcdmodel.ObjectEpochStateActive,
		}
		expectedPlacement := etcdmodel.PlacementRecord{
			RuntimeID:   source.GetRuntimeId(),
			ClusterID:   source.GetClusterId(),
			ObjectEpoch: sourceEpoch,
			Draining:    true,
		}
		targetRuntime := etcdmodel.RuntimeRecord{
			RuntimeAddress: preparedTarget.GetRuntimeAddress(),
			ClusterID:      preparedTarget.GetClusterId(),
		}
		targetRecord := etcdmodel.ObjectEpochRecord{
			RuntimeID:                 preparedTarget.GetRuntimeId(),
			RuntimeLeaseID:            preparedTarget.GetLeaseId(),
			ClusterID:                 preparedTarget.GetClusterId(),
			RecoverySourceObjectEpoch: sourceEpoch,
			RecoverySourceClusterID:   source.GetClusterId(),
			State:                     etcdmodel.ObjectEpochStateRecovering,
		}
		targetPlacement := etcdmodel.PlacementRecord{
			RuntimeID:   preparedTarget.GetRuntimeId(),
			ClusterID:   preparedTarget.GetClusterId(),
			ObjectEpoch: targetEpoch,
		}
		completedSource := expectedSource
		completedSource.State = etcdmodel.ObjectEpochStateDone
		completedSource.FinalSequence = finalSequence
		completedObject := expectedObject
		completedObject.CurrentObjectEpoch = targetEpoch

		encodedExpectedObject, err := etcdmodel.EncodeObjectRecord(expectedObject)
		if err != nil {
			return nil, status.Error(codes.Internal, "encode expected relocation object")
		}
		encodedExpectedSource, err := etcdmodel.EncodeObjectEpochRecord(expectedSource)
		if err != nil {
			return nil, status.Error(codes.Internal, "encode expected relocation source")
		}
		encodedExpectedPlacement, err := etcdmodel.EncodePlacementRecord(expectedPlacement)
		if err != nil {
			return nil, status.Error(codes.Internal, "encode expected relocation placement")
		}
		encodedTargetRuntime, err := etcdmodel.EncodeRuntimeRecord(targetRuntime)
		if err != nil {
			return nil, status.Error(codes.Internal, "encode expected relocation runtime")
		}
		encodedCompletedSource, err := etcdmodel.EncodeObjectEpochRecord(completedSource)
		if err != nil {
			return nil, status.Error(codes.Internal, "encode completed relocation source")
		}
		encodedTarget, err := etcdmodel.EncodeObjectEpochRecord(targetRecord)
		if err != nil {
			return nil, status.Error(codes.Internal, "encode relocation target epoch")
		}
		encodedTargetPlacement, err := etcdmodel.EncodePlacementRecord(targetPlacement)
		if err != nil {
			return nil, status.Error(codes.Internal, "encode relocation target placement")
		}
		encodedCompletedObject, err := etcdmodel.EncodeObjectRecord(completedObject)
		if err != nil {
			return nil, status.Error(codes.Internal, "encode relocated object")
		}
		targetRuntimeKey := etcdmodel.RuntimeKey(preparedTarget.GetClusterId(), preparedTarget.GetRuntimeId())
		transaction, err := r.etcd.Txn(ctx).If(
			clientv3.Compare(clientv3.Value(objectKey), "=", encodedExpectedObject),
			clientv3.Compare(clientv3.LeaseValue(objectKey), "=", 0),
			clientv3.Compare(clientv3.Value(sourceEpochKey), "=", encodedExpectedSource),
			clientv3.Compare(clientv3.LeaseValue(sourceEpochKey), "=", 0),
			clientv3.Compare(clientv3.Version(targetEpochKey), "=", 0),
			clientv3.Compare(clientv3.Value(placementKey), "=", encodedExpectedPlacement),
			clientv3.Compare(clientv3.LeaseValue(placementKey), "=", source.GetLeaseId()),
			clientv3.Compare(clientv3.Value(targetRuntimeKey), "=", encodedTargetRuntime),
			clientv3.Compare(clientv3.LeaseValue(targetRuntimeKey), "=", preparedTarget.GetLeaseId()),
		).Then(
			clientv3.OpPut(sourceEpochKey, encodedCompletedSource),
			clientv3.OpPut(targetEpochKey, encodedTarget),
			clientv3.OpPut(objectKey, encodedCompletedObject),
			clientv3.OpPut(placementKey, encodedTargetPlacement, clientv3.WithLease(clientv3.LeaseID(preparedTarget.GetLeaseId()))),
		).Else(
			clientv3.OpGet(objectKey),
			clientv3.OpGet(sourceEpochKey),
			clientv3.OpGet(targetEpochKey),
			clientv3.OpGet(placementKey),
			clientv3.OpGet(etcdmodel.RuntimePrefix(), clientv3.WithPrefix()),
		).Commit()
		if err != nil {
			return nil, relocationEtcdError(ctx, "commit relocation in etcd")
		}
		if transaction.Succeeded {
			return relocationPlacement(
				source,
				targetPlacement,
				targetRecord,
				targetRuntime,
				preparedTarget.GetLeaseId(),
			), nil
		}
		objects = transaction.Responses[0].GetResponseRange().Kvs
		sources = transaction.Responses[1].GetResponseRange().Kvs
		targets = transaction.Responses[2].GetResponseRange().Kvs
		placements = transaction.Responses[3].GetResponseRange().Kvs
		runtimes = transaction.Responses[4].GetResponseRange().Kvs
		haveState = true
	}

	for {
		if !haveState {
			state, err := r.etcd.Txn(ctx).Then(
				clientv3.OpGet(objectKey),
				clientv3.OpGet(sourceEpochKey),
				clientv3.OpGet(targetEpochKey),
				clientv3.OpGet(placementKey),
				clientv3.OpGet(etcdmodel.RuntimePrefix(), clientv3.WithPrefix()),
			).Commit()
			if err != nil {
				return nil, relocationEtcdError(ctx, "read relocation commit state from etcd")
			}
			objects = state.Responses[0].GetResponseRange().Kvs
			sources = state.Responses[1].GetResponseRange().Kvs
			targets = state.Responses[2].GetResponseRange().Kvs
			placements = state.Responses[3].GetResponseRange().Kvs
			runtimes = state.Responses[4].GetResponseRange().Kvs
		}
		haveState = false
		if relocationCommitted(objects, sources, targets, placements, source, finalSequence) {
			targetPlacement, err := committedRelocationPlacement(
				source, targets[0], placements[0], runtimes,
			)
			if err != nil {
				return nil, err
			}
			return targetPlacement, nil
		}
		if len(objects) != 1 || len(sources) != 1 || len(targets) != 0 || len(placements) != 1 {
			return nil, status.Error(codes.FailedPrecondition, "relocation source is no longer current")
		}

		objectKV := objects[0]
		object, err := etcdmodel.DecodeObjectRecord(objectKV)
		if err != nil || object.CurrentObjectEpoch != sourceEpoch || object.LatestActivatedObjectEpoch != sourceEpoch {
			return nil, status.Error(codes.FailedPrecondition, "relocation source is not the current active epoch")
		}
		sourceKV := sources[0]
		sourceRecord, err := etcdmodel.DecodeObjectEpochRecord(sourceKV)
		if err != nil || sourceRecord.State != etcdmodel.ObjectEpochStateActive ||
			sourceRecord.RuntimeID != source.GetRuntimeId() ||
			sourceRecord.RuntimeLeaseID != source.GetLeaseId() ||
			sourceRecord.ClusterID != source.GetClusterId() {
			return nil, status.Error(codes.FailedPrecondition, "relocation source epoch changed")
		}
		placementKV := placements[0]
		placementRecord, err := etcdmodel.DecodePlacementRecord(placementKV)
		if err != nil || !placementRecord.Draining ||
			!placementMatches(placementRecord, placementKV.Lease, source) {
			return nil, status.Error(codes.FailedPrecondition, "relocation placement is not draining")
		}

		targetRuntimeKV, err := selectRelocationCommitRuntime(
			targetClusterID, sourceRuntimeKey, source.GetLeaseId(), preparedTarget, runtimes,
		)
		if err != nil {
			return nil, err
		}
		targetRuntime, err := etcdmodel.DecodeRuntimeRecord(targetRuntimeKV.Value)
		if err != nil || targetRuntime.PlacementDisabled {
			continue
		}
		targetRuntimeID := strings.TrimPrefix(
			string(targetRuntimeKV.Key),
			etcdmodel.RuntimeClusterPrefix(targetRuntime.ClusterID),
		)
		if targetRuntimeID == string(targetRuntimeKV.Key) || targetRuntimeID == "" || strings.Contains(targetRuntimeID, "/") {
			return nil, status.Error(codes.Internal, "selected relocation runtime key is invalid")
		}

		sourceRecord.State = etcdmodel.ObjectEpochStateDone
		sourceRecord.FinalSequence = finalSequence
		targetRecord := etcdmodel.ObjectEpochRecord{
			RuntimeID:                 targetRuntimeID,
			RuntimeLeaseID:            targetRuntimeKV.Lease,
			ClusterID:                 targetRuntime.ClusterID,
			RecoverySourceObjectEpoch: sourceEpoch,
			RecoverySourceClusterID:   source.GetClusterId(),
			State:                     etcdmodel.ObjectEpochStateRecovering,
		}
		targetPlacement := etcdmodel.PlacementRecord{
			RuntimeID:   targetRuntimeID,
			ClusterID:   targetRuntime.ClusterID,
			ObjectEpoch: targetEpoch,
		}
		object.CurrentObjectEpoch = targetEpoch
		committedPlacement := relocationPlacement(
			source,
			targetPlacement,
			targetRecord,
			targetRuntime,
			targetRuntimeKV.Lease,
		)

		encodedSource, err := etcdmodel.EncodeObjectEpochRecord(sourceRecord)
		if err != nil {
			return nil, status.Error(codes.Internal, "encode completed relocation source")
		}
		encodedTarget, err := etcdmodel.EncodeObjectEpochRecord(targetRecord)
		if err != nil {
			return nil, status.Error(codes.Internal, "encode relocation target epoch")
		}
		encodedPlacement, err := etcdmodel.EncodePlacementRecord(targetPlacement)
		if err != nil {
			return nil, status.Error(codes.Internal, "encode relocation target placement")
		}
		encodedObject, err := etcdmodel.EncodeObjectRecord(object)
		if err != nil {
			return nil, status.Error(codes.Internal, "encode relocated object")
		}

		transaction, err := r.etcd.Txn(ctx).If(
			clientv3.Compare(clientv3.ModRevision(objectKey), "=", objectKV.ModRevision),
			clientv3.Compare(clientv3.ModRevision(sourceEpochKey), "=", sourceKV.ModRevision),
			clientv3.Compare(clientv3.Version(targetEpochKey), "=", 0),
			clientv3.Compare(clientv3.ModRevision(placementKey), "=", placementKV.ModRevision),
			clientv3.Compare(clientv3.LeaseValue(placementKey), "=", source.GetLeaseId()),
			clientv3.Compare(clientv3.ModRevision(string(targetRuntimeKV.Key)), "=", targetRuntimeKV.ModRevision),
			clientv3.Compare(clientv3.LeaseValue(string(targetRuntimeKV.Key)), "=", targetRuntimeKV.Lease),
		).Then(
			clientv3.OpPut(sourceEpochKey, encodedSource),
			clientv3.OpPut(targetEpochKey, encodedTarget),
			clientv3.OpPut(objectKey, encodedObject),
			clientv3.OpPut(placementKey, encodedPlacement, clientv3.WithLease(clientv3.LeaseID(targetRuntimeKV.Lease))),
		).Commit()
		if err != nil {
			return nil, relocationEtcdError(ctx, "commit relocation in etcd")
		}
		if transaction.Succeeded {
			return committedPlacement, nil
		}
	}
}

// selectRelocationCommitRuntime applies the commit-time policy to a fresh
// runtime snapshot. Release modes may choose a different runtime than their
// initial availability preflight. Pre-copy requires its prepared incarnation;
// if no eligible target remains, both paths roll the epoch forward locally.
func selectRelocationCommitRuntime(
	targetClusterID, sourceRuntimeKey string,
	sourceLeaseID int64,
	preparedTarget *nodev1.Placement,
	runtimes []*mvccpb.KeyValue,
) (*mvccpb.KeyValue, error) {
	var targetRuntimeKV *mvccpb.KeyValue
	if preparedTarget != nil {
		targetRuntimeKey := etcdmodel.RuntimeKey(preparedTarget.GetClusterId(), preparedTarget.GetRuntimeId())
		targetRuntimeKV = findRuntime(runtimes, targetRuntimeKey, preparedTarget.GetLeaseId())
	} else {
		var err error
		targetRuntimeKV, err = placementpolicy.SelectRelocationRuntime(targetClusterID, sourceRuntimeKey, runtimes)
		if err != nil && !errors.Is(err, placementpolicy.ErrNoEligibleRuntimes) {
			return nil, status.Error(codes.Internal, "relocation placement policy failed")
		}
	}
	if targetRuntimeKV != nil {
		return targetRuntimeKV, nil
	}
	source := findRuntime(runtimes, sourceRuntimeKey, sourceLeaseID)
	if source == nil {
		return nil, status.Error(codes.FailedPrecondition, "source runtime cannot accept relocation fallback")
	}
	return source, nil
}

func findRuntime(runtimes []*mvccpb.KeyValue, key string, leaseID int64) *mvccpb.KeyValue {
	for _, runtime := range runtimes {
		if string(runtime.Key) != key || runtime.Lease != leaseID {
			continue
		}
		record, err := etcdmodel.DecodeRuntimeRecord(runtime.Value)
		if err == nil && !record.PlacementDisabled {
			return runtime
		}
	}
	return nil
}

func committedRelocationPlacement(
	source *nodev1.Placement,
	targetKV *mvccpb.KeyValue,
	placementKV *mvccpb.KeyValue,
	runtimes []*mvccpb.KeyValue,
) (*nodev1.Placement, error) {
	target, err := etcdmodel.DecodeObjectEpochRecord(targetKV)
	if err != nil {
		return nil, status.Error(codes.Internal, "committed relocation target epoch is invalid")
	}
	record, err := etcdmodel.DecodePlacementRecord(placementKV)
	if err != nil {
		return nil, status.Error(codes.Internal, "committed relocation placement is invalid")
	}
	runtimeKey := etcdmodel.RuntimeKey(target.ClusterID, target.RuntimeID)
	for _, runtimeKV := range runtimes {
		if string(runtimeKV.Key) != runtimeKey || runtimeKV.Lease != target.RuntimeLeaseID {
			continue
		}
		runtime, err := etcdmodel.DecodeRuntimeRecord(runtimeKV.Value)
		if err != nil {
			return nil, status.Error(codes.Internal, "committed relocation runtime is invalid")
		}
		return relocationPlacement(
			source,
			record,
			target,
			runtime,
			runtimeKV.Lease,
		), nil
	}
	return nil, status.Error(codes.Unavailable, "committed relocation runtime is absent")
}

func relocationPlacement(
	source *nodev1.Placement,
	record etcdmodel.PlacementRecord,
	target etcdmodel.ObjectEpochRecord,
	runtime etcdmodel.RuntimeRecord,
	leaseID int64,
) *nodev1.Placement {
	return &nodev1.Placement{
		RuntimeId:                 record.RuntimeID,
		ObjectEpoch:               record.ObjectEpoch,
		LeaseId:                   leaseID,
		ClusterId:                 runtime.ClusterID,
		RuntimeAddress:            runtime.RuntimeAddress,
		RecoverySourceObjectEpoch: target.RecoverySourceObjectEpoch,
		RecoverySourceClusterId:   target.RecoverySourceClusterID,
		ObjectKind:                source.GetObjectKind(),
		ObjectId:                  source.GetObjectId(),
	}
}

func placementMatches(record etcdmodel.PlacementRecord, lease int64, source *nodev1.Placement) bool {
	return record.RuntimeID == source.GetRuntimeId() &&
		record.ClusterID == source.GetClusterId() &&
		record.ObjectEpoch == source.GetObjectEpoch() &&
		lease == source.GetLeaseId()
}

func relocationCommitted(
	objects, sources, targets, placements []*mvccpb.KeyValue,
	source *nodev1.Placement,
	finalSequence uint64,
) bool {
	if len(objects) != 1 || len(sources) != 1 || len(targets) != 1 || len(placements) != 1 {
		return false
	}
	object, objectErr := etcdmodel.DecodeObjectRecord(objects[0])
	sourceRecord, sourceErr := etcdmodel.DecodeObjectEpochRecord(sources[0])
	target, targetErr := etcdmodel.DecodeObjectEpochRecord(targets[0])
	placementRecord, placementErr := etcdmodel.DecodePlacementRecord(placements[0])
	return objectErr == nil && sourceErr == nil && targetErr == nil && placementErr == nil &&
		object.CurrentObjectEpoch == source.GetObjectEpoch()+1 &&
		(object.LatestActivatedObjectEpoch == source.GetObjectEpoch() ||
			object.LatestActivatedObjectEpoch == source.GetObjectEpoch()+1) &&
		sourceRecord.State == etcdmodel.ObjectEpochStateDone &&
		sourceRecord.FinalSequence == finalSequence &&
		target.RecoverySourceObjectEpoch == source.GetObjectEpoch() &&
		target.RecoverySourceClusterID == source.GetClusterId() &&
		(target.State == etcdmodel.ObjectEpochStateRecovering || target.State == etcdmodel.ObjectEpochStateActive) &&
		placementRecord.ObjectEpoch == source.GetObjectEpoch()+1 &&
		placementRecord.RuntimeID == target.RuntimeID &&
		placementRecord.ClusterID == target.ClusterID &&
		placements[0].Lease == target.RuntimeLeaseID &&
		!placementRecord.Draining
}

func relocationEtcdError(ctx context.Context, operation string) error {
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	return status.Error(codes.Unavailable, operation)
}

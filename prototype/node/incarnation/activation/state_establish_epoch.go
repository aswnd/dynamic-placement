package activation

import (
	"context"
	"math"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/etcdmodel"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (o *Activation) establishObjectEpoch(
	requestCtx context.Context,
	placement *nodev1.Placement,
	handover *nodev1.CompletedHandover,
) error {
	if placement == nil {
		return status.Error(codes.InvalidArgument, "request has no placement")
	}
	objectEpoch := placement.GetObjectEpoch()
	if objectEpoch == 0 || objectEpoch >= uint64(math.MaxInt64) {
		return status.Error(codes.InvalidArgument, "object epoch is out of range")
	}

	objectKind := placement.GetObjectKind()
	objectID := placement.GetObjectId()
	objectKey := etcdmodel.ObjectKey(objectKind, objectID)
	objectEpochKey := etcdmodel.ObjectEpochKey(objectKind, objectID, objectEpoch)
	placementKey := etcdmodel.PlacementKey(objectKind, objectID)
	clusterID := placement.GetClusterId()
	runtimeKey := etcdmodel.RuntimeKey(clusterID, placement.GetRuntimeId())
	var sourceKey string
	if placement.GetRecoverySourceObjectEpoch() != 0 && handover == nil {
		sourceKey = etcdmodel.ObjectEpochKey(objectKind, objectID, placement.GetRecoverySourceObjectEpoch())
	}
	if handover != nil && placement.GetRecoverySourceObjectEpoch() != 0 {
		if !completedHandoverMatchesPlacement(handover, placement) {
			return status.Error(codes.FailedPrecondition, "completed handover does not match recovering epoch")
		}
		established, err := o.tryEstablishHandoverEpoch(
			requestCtx,
			placement,
			objectKey,
			objectEpochKey,
			placementKey,
			runtimeKey,
		)
		if err != nil {
			return err
		}
		if established {
			return nil
		}
	}

	for {
		readOperations := []clientv3.Op{
			clientv3.OpGet(objectEpochKey),
			clientv3.OpGet(objectKey),
			clientv3.OpGet(placementKey),
			clientv3.OpGet(runtimeKey),
		}
		if sourceKey != "" {
			readOperations = append(readOperations, clientv3.OpGet(sourceKey))
		}
		readStage := o.startStartupStage("establish_epoch_snapshot")
		state, err := o.etcd.Txn(requestCtx).Then(readOperations...).Commit()
		readStage.End(err)
		if err != nil {
			return establishObjectEpochEtcdError(requestCtx, "read object epoch establishment state from etcd")
		}
		if len(state.Responses) != len(readOperations) {
			return status.Error(codes.Internal, "object epoch establishment lookup returned invalid state")
		}
		objectEpochs := state.Responses[0].GetResponseRange().Kvs
		if len(objectEpochs) > 1 {
			return status.Error(codes.Internal, "object epoch lookup returned invalid state")
		}
		if len(objectEpochs) == 0 {
			return status.Error(codes.NotFound, "object epoch not found")
		}
		objectEpochKV := objectEpochs[0]
		objectEpochRecord, err := etcdmodel.DecodeObjectEpochRecord(objectEpochKV)
		if err != nil {
			return status.Error(codes.Internal, "object epoch record is invalid")
		}
		if objectEpochRecord.RuntimeID != placement.GetRuntimeId() ||
			objectEpochRecord.RuntimeLeaseID != placement.GetLeaseId() ||
			objectEpochRecord.ClusterID != clusterID {
			return status.Error(codes.FailedPrecondition, "object epoch assignment does not match placement")
		}
		if objectEpochRecord.RecoverySourceObjectEpoch != placement.GetRecoverySourceObjectEpoch() ||
			objectEpochRecord.RecoverySourceClusterID != placement.GetRecoverySourceClusterId() {
			return status.Error(codes.FailedPrecondition, "object epoch recovery source does not match its assignment")
		}
		switch objectEpochRecord.State {
		case etcdmodel.ObjectEpochStateActive:
			return nil
		case etcdmodel.ObjectEpochStateAbandoned:
			return status.Error(codes.FailedPrecondition, "object epoch was abandoned")
		case etcdmodel.ObjectEpochStateRecovering:
		default:
			return status.Error(codes.Internal, "object epoch record has invalid activation state")
		}
		var sourceKV *mvccpb.KeyValue
		if sourceEpoch := objectEpochRecord.RecoverySourceObjectEpoch; sourceEpoch != 0 {
			if handover != nil {
				if !completedHandoverMatchesPlacement(handover, placement) {
					return status.Error(codes.FailedPrecondition, "completed handover does not match recovering epoch")
				}
			} else {
				sources := state.Responses[4].GetResponseRange().Kvs
				if len(sources) != 1 {
					return status.Error(codes.FailedPrecondition, "recovery source is absent")
				}
				sourceKV = sources[0]
				source, err := etcdmodel.DecodeObjectEpochRecord(sourceKV)
				if err != nil || source.State != etcdmodel.ObjectEpochStateDone {
					return status.Error(codes.FailedPrecondition, "recovery source is not done")
				}
			}
		}

		objects := state.Responses[1].GetResponseRange().Kvs
		placements := state.Responses[2].GetResponseRange().Kvs
		runtimes := state.Responses[3].GetResponseRange().Kvs
		if len(objects) > 1 || len(placements) > 1 || len(runtimes) > 1 {
			return status.Error(codes.Internal, "object epoch establishment lookup returned invalid state")
		}

		if len(objects) != 1 {
			return status.Error(codes.Internal, "object index is absent for existing object epoch")
		}
		objectKV := objects[0]
		objectRecord, err := etcdmodel.DecodeObjectRecord(objectKV)
		if err != nil {
			return status.Error(codes.Internal, "object record is invalid")
		}
		if objectRecord.CurrentObjectEpoch != objectEpoch {
			return status.Error(codes.FailedPrecondition, "object epoch is not current")
		}

		if len(placements) != 1 || len(runtimes) != 1 {
			return status.Error(codes.FailedPrecondition, "object epoch has no matching live placement")
		}
		placementKV := placements[0]
		runtimeKV := runtimes[0]
		if placementKV.Lease <= 0 ||
			placementKV.Lease != runtimeKV.Lease ||
			placementKV.Lease != objectEpochRecord.RuntimeLeaseID {
			return status.Error(codes.Internal, "placement and runtime leases do not match")
		}
		placementRecord, err := etcdmodel.DecodePlacementRecord(placementKV)
		if err != nil {
			return status.Error(codes.Internal, "placement record is invalid")
		}
		runtimeRecord, err := etcdmodel.DecodeRuntimeRecord(runtimeKV.Value)
		if err != nil {
			return status.Error(codes.Internal, "runtime record is invalid")
		}
		if placementRecord.ObjectEpoch != objectEpoch ||
			placementRecord.RuntimeID != objectEpochRecord.RuntimeID ||
			placementRecord.ClusterID != objectEpochRecord.ClusterID ||
			runtimeRecord.ClusterID != objectEpochRecord.ClusterID ||
			placementKV.Lease != placement.GetLeaseId() ||
			runtimeRecord.RuntimeAddress != placement.GetRuntimeAddress() {
			return status.Error(codes.Internal, "object epoch assignment does not match placement")
		}

		objectEpochRecord.State = etcdmodel.ObjectEpochStateActive
		objectRecord.LatestActivatedObjectEpoch = objectEpoch
		encodedObjectEpoch, err := etcdmodel.EncodeObjectEpochRecord(objectEpochRecord)
		if err != nil {
			return status.Error(codes.Internal, "encode object epoch record")
		}
		encodedObject, err := etcdmodel.EncodeObjectRecord(objectRecord)
		if err != nil {
			return status.Error(codes.Internal, "encode object record")
		}
		comparisons := []clientv3.Cmp{
			clientv3.Compare(clientv3.ModRevision(objectKey), "=", objectKV.ModRevision),
			clientv3.Compare(clientv3.ModRevision(objectEpochKey), "=", objectEpochKV.ModRevision),
			clientv3.Compare(clientv3.ModRevision(placementKey), "=", placementKV.ModRevision),
			clientv3.Compare(clientv3.LeaseValue(placementKey), "=", placementKV.Lease),
			clientv3.Compare(clientv3.ModRevision(runtimeKey), "=", runtimeKV.ModRevision),
			clientv3.Compare(clientv3.LeaseValue(runtimeKey), "=", placementKV.Lease),
		}
		if sourceKV != nil {
			comparisons = append(comparisons, clientv3.Compare(clientv3.ModRevision(sourceKey), "=", sourceKV.ModRevision))
		}
		writeOperations := []clientv3.Op{
			clientv3.OpPut(objectEpochKey, encodedObjectEpoch),
			clientv3.OpPut(objectKey, encodedObject),
		}
		commitStage := o.startStartupStage("establish_epoch_commit")
		transaction, err := o.etcd.Txn(requestCtx).If(comparisons...).Then(writeOperations...).Commit()
		commitStage.End(err, "succeeded", err == nil && transaction.Succeeded)
		if err != nil {
			return establishObjectEpochEtcdError(requestCtx, "establish object epoch in etcd")
		}
		if transaction.Succeeded {
			return nil
		}
	}
}

func completedHandoverMatchesPlacement(
	handover *nodev1.CompletedHandover,
	placement *nodev1.Placement,
) bool {
	return handover != nil && placement != nil &&
		handover.GetSourceObjectEpoch() == placement.GetRecoverySourceObjectEpoch() &&
		handover.GetTargetObjectEpoch() == placement.GetObjectEpoch() &&
		handover.GetTargetRuntimeId() == placement.GetRuntimeId() &&
		handover.GetTargetLeaseId() == placement.GetLeaseId()
}

func (o *Activation) tryEstablishHandoverEpoch(
	requestCtx context.Context,
	placement *nodev1.Placement,
	objectKey, objectEpochKey, placementKey, runtimeKey string,
) (bool, error) {
	objectEpoch := placement.GetObjectEpoch()
	sourceEpoch := placement.GetRecoverySourceObjectEpoch()
	expectedObject := etcdmodel.ObjectRecord{
		CurrentObjectEpoch:         objectEpoch,
		LatestActivatedObjectEpoch: sourceEpoch,
	}
	activeObject := expectedObject
	activeObject.LatestActivatedObjectEpoch = objectEpoch
	expectedEpoch := etcdmodel.ObjectEpochRecord{
		RuntimeID:                 placement.GetRuntimeId(),
		RuntimeLeaseID:            placement.GetLeaseId(),
		ClusterID:                 placement.GetClusterId(),
		RecoverySourceObjectEpoch: sourceEpoch,
		RecoverySourceClusterID:   placement.GetRecoverySourceClusterId(),
		State:                     etcdmodel.ObjectEpochStateRecovering,
	}
	activeEpoch := expectedEpoch
	activeEpoch.State = etcdmodel.ObjectEpochStateActive
	expectedPlacement := etcdmodel.PlacementRecord{
		RuntimeID:   placement.GetRuntimeId(),
		ClusterID:   placement.GetClusterId(),
		ObjectEpoch: objectEpoch,
	}
	expectedRuntime := etcdmodel.RuntimeRecord{
		RuntimeAddress: placement.GetRuntimeAddress(),
		ClusterID:      placement.GetClusterId(),
	}

	encodedExpectedObject, err := etcdmodel.EncodeObjectRecord(expectedObject)
	if err != nil {
		return false, status.Error(codes.Internal, "encode expected handover object")
	}
	encodedActiveObject, err := etcdmodel.EncodeObjectRecord(activeObject)
	if err != nil {
		return false, status.Error(codes.Internal, "encode active handover object")
	}
	encodedExpectedEpoch, err := etcdmodel.EncodeObjectEpochRecord(expectedEpoch)
	if err != nil {
		return false, status.Error(codes.Internal, "encode expected handover epoch")
	}
	encodedActiveEpoch, err := etcdmodel.EncodeObjectEpochRecord(activeEpoch)
	if err != nil {
		return false, status.Error(codes.Internal, "encode active handover epoch")
	}
	encodedExpectedPlacement, err := etcdmodel.EncodePlacementRecord(expectedPlacement)
	if err != nil {
		return false, status.Error(codes.Internal, "encode expected handover placement")
	}
	encodedExpectedRuntime, err := etcdmodel.EncodeRuntimeRecord(expectedRuntime)
	if err != nil {
		return false, status.Error(codes.Internal, "encode expected handover runtime")
	}

	stage := o.startStartupStage("establish_epoch_fast_commit")
	transaction, err := o.etcd.Txn(requestCtx).If(
		clientv3.Compare(clientv3.Value(objectKey), "=", encodedExpectedObject),
		clientv3.Compare(clientv3.LeaseValue(objectKey), "=", 0),
		clientv3.Compare(clientv3.Value(objectEpochKey), "=", encodedExpectedEpoch),
		clientv3.Compare(clientv3.LeaseValue(objectEpochKey), "=", 0),
		clientv3.Compare(clientv3.Value(placementKey), "=", encodedExpectedPlacement),
		clientv3.Compare(clientv3.LeaseValue(placementKey), "=", placement.GetLeaseId()),
		clientv3.Compare(clientv3.Value(runtimeKey), "=", encodedExpectedRuntime),
		clientv3.Compare(clientv3.LeaseValue(runtimeKey), "=", placement.GetLeaseId()),
	).Then(
		clientv3.OpPut(objectEpochKey, encodedActiveEpoch),
		clientv3.OpPut(objectKey, encodedActiveObject),
	).Commit()
	stage.End(err, "succeeded", err == nil && transaction.Succeeded)
	if err != nil {
		return false, establishObjectEpochEtcdError(requestCtx, "establish handover epoch in etcd")
	}
	return transaction.Succeeded, nil
}

func establishObjectEpochEtcdError(requestCtx context.Context, operation string) error {
	if requestCtx.Err() != nil {
		return status.FromContextError(requestCtx.Err()).Err()
	}
	return status.Error(codes.Unavailable, operation)
}

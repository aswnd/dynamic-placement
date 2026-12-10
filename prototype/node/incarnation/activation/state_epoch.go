package activation

import (
	"context"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/etcdmodel"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (o *Activation) readObjectEpoch(
	ctx context.Context,
	objectKind string,
	objectID, objectEpoch uint64,
) (etcdmodel.ObjectEpochRecord, error) {
	response, err := o.etcd.Get(ctx, etcdmodel.ObjectEpochKey(objectKind, objectID, objectEpoch))
	if err != nil {
		return etcdmodel.ObjectEpochRecord{}, status.Error(codes.Unavailable, "read object epoch from etcd")
	}
	if len(response.Kvs) != 1 {
		return etcdmodel.ObjectEpochRecord{}, status.Error(codes.NotFound, "object epoch not found")
	}
	record, err := etcdmodel.DecodeObjectEpochRecord(response.Kvs[0])
	if err != nil {
		return etcdmodel.ObjectEpochRecord{}, status.Error(codes.Internal, "object epoch record is invalid")
	}
	return record, nil
}

func (o *Activation) completeRecoverySource(
	ctx context.Context,
	placement *nodev1.Placement,
	finalSequence uint64,
) error {
	objectKind := placement.GetObjectKind()
	objectID := placement.GetObjectId()
	sourceEpoch := placement.GetRecoverySourceObjectEpoch()
	sourceKey := etcdmodel.ObjectEpochKey(objectKind, objectID, sourceEpoch)
	targetKey := etcdmodel.ObjectEpochKey(objectKind, objectID, placement.GetObjectEpoch())
	objectKey := etcdmodel.ObjectKey(objectKind, objectID)
	placementKey := etcdmodel.PlacementKey(objectKind, objectID)
	targetRuntimeKey := etcdmodel.RuntimeKey(placement.GetClusterId(), placement.GetRuntimeId())

	for {
		state, err := o.etcd.Txn(ctx).Then(
			clientv3.OpGet(sourceKey),
			clientv3.OpGet(targetKey),
			clientv3.OpGet(objectKey),
			clientv3.OpGet(placementKey),
			clientv3.OpGet(targetRuntimeKey),
		).Commit()
		if err != nil {
			return establishObjectEpochEtcdError(ctx, "read recovery completion state from etcd")
		}
		if len(state.Responses) != 5 {
			return status.Error(codes.Internal, "recovery completion lookup returned invalid state")
		}
		sources := state.Responses[0].GetResponseRange().Kvs
		targets := state.Responses[1].GetResponseRange().Kvs
		objects := state.Responses[2].GetResponseRange().Kvs
		placements := state.Responses[3].GetResponseRange().Kvs
		runtimes := state.Responses[4].GetResponseRange().Kvs
		if len(sources) != 1 || len(targets) != 1 || len(objects) != 1 ||
			len(placements) != 1 || len(runtimes) != 1 {
			return status.Error(codes.FailedPrecondition, "recovery assignment is no longer live")
		}
		sourceKV := sources[0]
		source, err := etcdmodel.DecodeObjectEpochRecord(sourceKV)
		if err != nil {
			return status.Error(codes.Internal, "recovery source object epoch is invalid")
		}
		if source.State == etcdmodel.ObjectEpochStateDone {
			if source.FinalSequence != finalSequence {
				return status.Error(codes.DataLoss, "recovery source final sequence changed")
			}
			return nil
		}
		if source.State != etcdmodel.ObjectEpochStateActive {
			return status.Error(codes.FailedPrecondition, "recovery source is not active")
		}
		targetKV := targets[0]
		target, err := etcdmodel.DecodeObjectEpochRecord(targetKV)
		if err != nil || target.State != etcdmodel.ObjectEpochStateRecovering ||
			target.RecoverySourceObjectEpoch != sourceEpoch {
			return status.Error(codes.FailedPrecondition, "target no longer recovers from source")
		}
		objectKV := objects[0]
		object, err := etcdmodel.DecodeObjectRecord(objectKV)
		if err != nil || object.CurrentObjectEpoch != placement.GetObjectEpoch() {
			return status.Error(codes.FailedPrecondition, "recovering object epoch is not current")
		}
		placementKV := placements[0]
		placementRecord, err := etcdmodel.DecodePlacementRecord(placementKV)
		if err != nil || placementRecord.ObjectEpoch != placement.GetObjectEpoch() ||
			placementRecord.RuntimeID != placement.GetRuntimeId() || placementKV.Lease != placement.GetLeaseId() {
			return status.Error(codes.FailedPrecondition, "recovering placement changed")
		}
		runtimeKV := runtimes[0]
		if runtimeKV.Lease != placement.GetLeaseId() {
			return status.Error(codes.FailedPrecondition, "recovering runtime lease changed")
		}

		source.State = etcdmodel.ObjectEpochStateDone
		source.FinalSequence = finalSequence
		encodedSource, err := etcdmodel.EncodeObjectEpochRecord(source)
		if err != nil {
			return status.Error(codes.Internal, "encode completed recovery source")
		}
		sourceRuntimeKey := etcdmodel.RuntimeKey(source.ClusterID, source.RuntimeID)
		sourceRuntime, err := o.etcd.Get(ctx, sourceRuntimeKey)
		if err != nil {
			return establishObjectEpochEtcdError(ctx, "verify recovery source lease in etcd")
		}
		if len(sourceRuntime.Kvs) > 1 {
			return status.Error(codes.Internal, "recovery source runtime lookup returned invalid state")
		}
		if len(sourceRuntime.Kvs) == 1 && sourceRuntime.Kvs[0].Lease == source.RuntimeLeaseID {
			return status.Error(codes.FailedPrecondition, "recovery source owner lease is still live")
		}
		transaction, err := o.etcd.Txn(ctx).If(
			clientv3.Compare(clientv3.ModRevision(sourceKey), "=", sourceKV.ModRevision),
			clientv3.Compare(clientv3.ModRevision(targetKey), "=", targetKV.ModRevision),
			clientv3.Compare(clientv3.ModRevision(objectKey), "=", objectKV.ModRevision),
			clientv3.Compare(clientv3.ModRevision(placementKey), "=", placementKV.ModRevision),
			clientv3.Compare(clientv3.LeaseValue(placementKey), "=", placement.GetLeaseId()),
			clientv3.Compare(clientv3.ModRevision(targetRuntimeKey), "=", runtimeKV.ModRevision),
			clientv3.Compare(clientv3.LeaseValue(targetRuntimeKey), "=", placement.GetLeaseId()),
			clientv3.Compare(clientv3.LeaseValue(sourceRuntimeKey), "!=", source.RuntimeLeaseID),
		).Then(clientv3.OpPut(sourceKey, encodedSource)).Commit()
		if err != nil {
			return establishObjectEpochEtcdError(ctx, "complete recovery source in etcd")
		}
		if transaction.Succeeded {
			return nil
		}
	}
}

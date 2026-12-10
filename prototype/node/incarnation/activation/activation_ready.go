package activation

import (
	"context"

	"prototype/internal/etcdmodel"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// publishActivationReady records the point at which startup has fully
// initialized the object. The lease-bound marker is observability state: its
// transaction also verifies that this activation is still the live placement.
func (o *Activation) publishActivationReady(ctx context.Context) error {
	objectKey := etcdmodel.ObjectKey(o.key.Kind, o.key.ID)
	placementKey := etcdmodel.PlacementKey(o.key.Kind, o.key.ID)
	runtimeKey := etcdmodel.RuntimeKey(o.placement.GetClusterId(), o.placement.GetRuntimeId())
	readyKey := etcdmodel.ActivationReadyKey(o.key.Kind, o.key.ID)
	ready, err := etcdmodel.EncodeActivationReadyRecord(etcdmodel.ActivationReadyRecord{
		RuntimeID:    o.placement.GetRuntimeId(),
		ClusterID:    o.placement.GetClusterId(),
		ObjectEpoch:  o.placement.GetObjectEpoch(),
		RuntimeLease: o.placement.GetLeaseId(),
	})
	if err != nil {
		return status.Error(codes.Internal, "encode activation readiness")
	}

	for {
		state, err := o.etcd.Txn(ctx).Then(
			clientv3.OpGet(objectKey),
			clientv3.OpGet(placementKey),
			clientv3.OpGet(runtimeKey),
		).Commit()
		if err != nil {
			return establishObjectEpochEtcdError(ctx, "read activation readiness state from etcd")
		}
		if len(state.Responses) != 3 {
			return status.Error(codes.Internal, "activation readiness lookup returned invalid state")
		}
		objects := state.Responses[0].GetResponseRange().Kvs
		placements := state.Responses[1].GetResponseRange().Kvs
		runtimes := state.Responses[2].GetResponseRange().Kvs
		if len(objects) != 1 || len(placements) != 1 || len(runtimes) != 1 {
			return status.Error(codes.FailedPrecondition, "activation readiness assignment is no longer live")
		}
		object, err := etcdmodel.DecodeObjectRecord(objects[0])
		if err != nil || object.CurrentObjectEpoch != o.placement.GetObjectEpoch() ||
			object.LatestActivatedObjectEpoch != o.placement.GetObjectEpoch() {
			return status.Error(codes.FailedPrecondition, "activation epoch is not current and active")
		}
		placement, err := etcdmodel.DecodePlacementRecord(placements[0])
		if err != nil || placement.Draining || placement.RuntimeID != o.placement.GetRuntimeId() ||
			placement.ClusterID != o.placement.GetClusterId() ||
			placement.ObjectEpoch != o.placement.GetObjectEpoch() ||
			placements[0].Lease != o.placement.GetLeaseId() {
			return status.Error(codes.FailedPrecondition, "activation placement changed before readiness")
		}
		runtime, err := etcdmodel.DecodeRuntimeRecord(runtimes[0].Value)
		if err != nil || runtime.PlacementDisabled || runtime.ClusterID != o.placement.GetClusterId() ||
			runtime.RuntimeAddress != o.placement.GetRuntimeAddress() ||
			runtimes[0].Lease != o.placement.GetLeaseId() {
			return status.Error(codes.FailedPrecondition, "activation runtime changed before readiness")
		}

		transaction, err := o.etcd.Txn(ctx).If(
			clientv3.Compare(clientv3.ModRevision(objectKey), "=", objects[0].ModRevision),
			clientv3.Compare(clientv3.ModRevision(placementKey), "=", placements[0].ModRevision),
			clientv3.Compare(clientv3.LeaseValue(placementKey), "=", o.placement.GetLeaseId()),
			clientv3.Compare(clientv3.ModRevision(runtimeKey), "=", runtimes[0].ModRevision),
			clientv3.Compare(clientv3.LeaseValue(runtimeKey), "=", o.placement.GetLeaseId()),
		).Then(
			clientv3.OpPut(readyKey, ready, clientv3.WithLease(clientv3.LeaseID(o.placement.GetLeaseId()))),
		).Commit()
		if err != nil {
			return establishObjectEpochEtcdError(ctx, "publish activation readiness in etcd")
		}
		if transaction.Succeeded {
			return nil
		}
	}
}

package incarnation

import (
	"context"
	"log"
	"time"

	"prototype/internal/etcdmodel"
	"prototype/internal/retry"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	disablePlacementsInitialBackoff = 100 * time.Millisecond
	disablePlacementsMaxBackoff     = time.Second
	disableBeforeFenceTimeout       = 5 * time.Second
)

// DisablePlacements removes this incarnation from future placement decisions
// without disturbing placements already attached to its lease.
func (r *Incarnation) DisablePlacements(ctx context.Context) error {
	return retry.Do(ctx, retry.Backoff{
		Initial: disablePlacementsInitialBackoff,
		Maximum: disablePlacementsMaxBackoff,
	}, func(err error) bool {
		return status.Code(err) == codes.Unavailable
	}, func() error {
		return r.disablePlacementsOnce(ctx)
	})
}

func (r *Incarnation) disablePlacementsOnce(ctx context.Context) error {
	leaseID := clientv3.LeaseID(r.leaseIDValue())
	if leaseID <= 0 {
		return status.Error(codes.FailedPrecondition, "runtime has no installed lease")
	}

	runtimeKey := etcdmodel.RuntimeKey(r.clusterID, r.runtimeID)
	for {
		response, err := r.etcd.Get(ctx, runtimeKey)
		if err != nil {
			return status.Error(codes.Unavailable, "read runtime registration from etcd")
		}
		if len(response.Kvs) != 1 {
			return status.Error(codes.FailedPrecondition, "runtime lease no longer owns the registration")
		}

		runtimeKV := response.Kvs[0]
		record, err := etcdmodel.DecodeRuntimeRecord(runtimeKV.Value)
		if err != nil || record.ClusterID != r.clusterID || record.RuntimeAddress != r.runtimeAddress || runtimeKV.Lease == 0 {
			return status.Error(codes.Internal, "runtime registration is invalid")
		}
		if clientv3.LeaseID(runtimeKV.Lease) != leaseID {
			return status.Error(codes.FailedPrecondition, "runtime lease no longer owns the registration")
		}
		if record.PlacementDisabled {
			return nil
		}

		record.PlacementDisabled = true
		encodedRecord, err := etcdmodel.EncodeRuntimeRecord(record)
		if err != nil {
			return status.Error(codes.Internal, "encode runtime registration")
		}
		transaction, err := r.etcd.Txn(ctx).
			If(
				clientv3.Compare(clientv3.ModRevision(runtimeKey), "=", runtimeKV.ModRevision),
				clientv3.Compare(clientv3.LeaseValue(runtimeKey), "=", runtimeKV.Lease),
			).
			Then(clientv3.OpPut(runtimeKey, encodedRecord, clientv3.WithLease(leaseID))).
			Commit()
		if err != nil {
			return status.Error(codes.Unavailable, "disable runtime placements in etcd")
		}
		if transaction.Succeeded {
			return nil
		}
	}
}

// disablePlacementsAndFence is used for terminal activation startup failures.
// Publishing retirement first prevents another object from being assigned
// while the supervisor is tearing down the failed incarnation.
func (r *Incarnation) disablePlacementsAndFence() {
	ctx, cancel := context.WithTimeout(context.Background(), disableBeforeFenceTimeout)
	err := r.DisablePlacements(ctx)
	cancel()
	if err != nil {
		log.Printf("disable runtime placements before fencing: %v", err)
	}
	r.FenceWithReason("activation_startup_failure")
}

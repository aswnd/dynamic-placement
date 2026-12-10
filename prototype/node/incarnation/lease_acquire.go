package incarnation

import (
	"context"
	"fmt"
	"time"

	"prototype/internal/etcdmodel"
	"prototype/internal/retry"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	leaseTTLSeconds                 = 15
	registrationRetryInitialBackoff = 100 * time.Millisecond
	registrationRetryMaxBackoff     = time.Second
	acquireLeaseInitialBackoff      = time.Second
	acquireLeaseMaxBackoff          = 8 * time.Second
	safetyMargin                    = time.Second
)

// Acquire obtains and installs a locally valid runtime lease, retrying
// transient etcd failures until the runtime is stopped.
func (r *Incarnation) Acquire(mainCtx context.Context) error {
	err := retry.Do(mainCtx, retry.Backoff{
		Initial: acquireLeaseInitialBackoff,
		Maximum: acquireLeaseMaxBackoff,
	}, func(err error) bool {
		return status.Code(err) == codes.Unavailable
	}, func() error {
		return r.acquireOnce(mainCtx)
	})
	if err != nil && err == mainCtx.Err() {
		return fmt.Errorf("acquire runtime lease: %w", mainCtx.Err())
	}
	return err
}

func (r *Incarnation) acquireOnce(mainCtx context.Context) error {
	requestStartedAt := time.Now()
	runtimeKey := etcdmodel.RuntimeKey(r.clusterID, r.runtimeID)
	runtimeRecord, err := etcdmodel.EncodeRuntimeRecord(etcdmodel.RuntimeRecord{
		RuntimeAddress: r.runtimeAddress,
		ClusterID:      r.clusterID,
	})
	if err != nil {
		return fmt.Errorf("acquire runtime lease: %w", status.Error(codes.Internal, "encode runtime record"))
	}

	lease, err := r.etcd.Grant(mainCtx, leaseTTLSeconds)
	if err != nil {
		return fmt.Errorf("acquire runtime lease: %w", status.Error(codes.Unavailable, "grant runtime lease in etcd"))
	}
	registrationDeadline := time.Now().
		Add(time.Duration(lease.TTL) * time.Second).
		Add(-safetyMargin)

	registrationCtx, cancelRegistration := context.WithDeadline(mainCtx, registrationDeadline)
	defer cancelRegistration()
	var transaction *clientv3.TxnResponse
	err = retry.Do(registrationCtx, retry.Backoff{
		Initial: registrationRetryInitialBackoff,
		Maximum: registrationRetryMaxBackoff,
	}, func(error) bool {
		return true
	}, func() error {
		transaction, err = r.etcd.Txn(registrationCtx).
			If(clientv3.Compare(clientv3.Version(runtimeKey), "=", 0)).
			Then(clientv3.OpPut(runtimeKey, runtimeRecord, clientv3.WithLease(lease.ID))).
			Else(clientv3.OpGet(runtimeKey)).
			Commit()
		return err
	})
	if err != nil {
		if !time.Now().Before(registrationDeadline) {
			return fmt.Errorf("acquire runtime lease: %w", status.Error(codes.Unavailable, "runtime registration lease expired during acquisition"))
		}
		return fmt.Errorf("acquire runtime lease: %w", status.Error(codes.Unavailable, "write runtime to etcd"))
	}

	leaseID := int64(lease.ID)
	ttlSeconds := lease.TTL
	// Reusing the granted lease across retries lets a successful prior write
	// be identified by lease ID without adopting another incarnation's lease.
	if !transaction.Succeeded {
		existing := transaction.Responses[0].GetResponseRange().Kvs
		if len(existing) != 1 {
			_, _ = r.etcd.Revoke(mainCtx, lease.ID)
			return fmt.Errorf("acquire runtime lease: %w", status.Error(codes.Internal, "runtime registration lookup returned invalid state"))
		}
		existingRecord, err := etcdmodel.DecodeRuntimeRecord(existing[0].Value)
		if err != nil || existingRecord.ClusterID != r.clusterID || existing[0].Lease == 0 {
			_, _ = r.etcd.Revoke(mainCtx, lease.ID)
			return fmt.Errorf("acquire runtime lease: %w", status.Error(codes.Internal, "runtime registration is invalid"))
		}
		if clientv3.LeaseID(existing[0].Lease) != lease.ID {
			_, _ = r.etcd.Revoke(mainCtx, lease.ID)
			return fmt.Errorf("acquire runtime lease: %w", status.Error(codes.Unavailable, "runtime ID still has another live incarnation"))
		}
		if existingRecord.RuntimeAddress != r.runtimeAddress {
			_, _ = r.etcd.Revoke(mainCtx, lease.ID)
			return fmt.Errorf("acquire runtime lease: %w", status.Error(codes.Internal, "runtime registration address changed during acquisition"))
		}

		existingLease, err := r.etcd.TimeToLive(mainCtx, lease.ID)
		if err != nil || existingLease.TTL <= 0 {
			return fmt.Errorf("acquire runtime lease: %w", status.Error(codes.Unavailable, "read acquired runtime lease from etcd"))
		}
		ttlSeconds = existingLease.TTL
	}
	if ttlSeconds <= 0 {
		return fmt.Errorf("etcd returned invalid lease TTL %d", ttlSeconds)
	}
	validUntil := requestStartedAt.
		Add(time.Duration(ttlSeconds) * time.Second).
		Add(-safetyMargin)
	if !time.Now().Before(validUntil) {
		_, _ = r.etcd.Revoke(mainCtx, clientv3.LeaseID(leaseID))
		return status.Error(codes.Unavailable, "acquired runtime lease has no local serving time remaining")
	}

	r.installLease(leaseID, validUntil)
	return nil
}

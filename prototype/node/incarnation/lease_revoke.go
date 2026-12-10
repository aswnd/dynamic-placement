package incarnation

import (
	"context"
	"errors"
	"fmt"
	"time"

	"prototype/internal/etcdmodel"
	"prototype/internal/retry"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	revokeLeaseTimeout        = 5 * time.Second
	revokeLeaseInitialBackoff = time.Second
	revokeLeaseMaxBackoff     = 2 * time.Second
)

// Revoke relinquishes the current runtime lease with a bounded background
// request.
func (r *Incarnation) Revoke(shutdownCtx context.Context) error {
	// Registration removal allows a node to reassign every object owned by
	// this runtime. Permanently fence the runtime before making that removal
	// possible, regardless of which call path initiated revoke.
	r.FenceWithReason("lease_revoke")

	backgroundCtx := context.WithoutCancel(shutdownCtx)
	revokeDeadline := time.Now().Add(revokeLeaseTimeout)
	if shutdownDeadline, ok := shutdownCtx.Deadline(); ok && shutdownDeadline.Before(revokeDeadline) {
		revokeDeadline = shutdownDeadline
	}
	revokeCtx, cancel := context.WithDeadline(backgroundCtx, revokeDeadline)
	defer cancel()

	err := retry.Do(revokeCtx, retry.Backoff{
		Initial: revokeLeaseInitialBackoff,
		Maximum: revokeLeaseMaxBackoff,
	}, func(err error) bool {
		return status.Code(err) == codes.Unavailable
	}, func() error {
		return r.revokeLease(revokeCtx)
	})
	if err == nil {
		return nil
	}
	return fmt.Errorf("revoke runtime lease: %w", err)
}

func (r *Incarnation) revokeLease(ctx context.Context) error {
	leaseID := clientv3.LeaseID(r.leaseIDValue())
	runtime, err := r.etcd.Get(ctx, etcdmodel.RuntimeKey(r.clusterID, r.runtimeID))
	if err != nil {
		return status.Error(codes.Unavailable, "read runtime registration from etcd")
	}
	if len(runtime.Kvs) > 1 {
		return status.Error(codes.Internal, "runtime registration lookup returned invalid state")
	}
	if len(runtime.Kvs) == 1 {
		record, err := etcdmodel.DecodeRuntimeRecord(runtime.Kvs[0].Value)
		if err != nil || record.ClusterID != r.clusterID || runtime.Kvs[0].Lease == 0 {
			return status.Error(codes.Internal, "runtime registration is invalid")
		}
	}
	if len(runtime.Kvs) == 0 || clientv3.LeaseID(runtime.Kvs[0].Lease) != leaseID {
		existingLease, err := r.etcd.TimeToLive(ctx, leaseID)
		if errors.Is(err, rpctypes.ErrLeaseNotFound) || err == nil && existingLease.TTL < 0 {
			return nil
		}
		if err != nil {
			return status.Error(codes.Unavailable, "read runtime lease from etcd")
		}
		return status.Error(codes.FailedPrecondition, "runtime lease does not own the registration")
	}
	_, err = r.etcd.Revoke(ctx, leaseID)
	if errors.Is(err, rpctypes.ErrLeaseNotFound) {
		return nil
	}
	if err != nil {
		return status.Error(codes.Unavailable, "revoke runtime lease in etcd")
	}
	return nil
}

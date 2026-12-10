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

const renewLeaseRetryInterval = time.Second

// RenewLease renews the installed lease and fences the runtime if ownership is
// lost or the local lease deadline expires.
func (r *Incarnation) RenewLease() {
	defer r.FenceWithReason("lease_renewal_stopped")

	if r.checkFenced() {
		return
	}
	delay := time.Until(r.leaseDeadline()) / 3
	for {
		if err := retry.Wait(r.fenceCtx, delay); err != nil {
			return
		}
		deadline := r.leaseDeadline()
		if time.Until(deadline) <= 0 {
			return
		}

		renewOnceCtx, cancelRenewOnce := context.WithDeadline(r.fenceCtx, deadline)
		validUntil, err := r.renewOnce(renewOnceCtx)
		cancelRenewOnce()
		if err == nil && r.extendLease(validUntil) {
			delay = time.Until(r.leaseDeadline()) / 3
			continue
		}

		if r.checkFenced() {
			return
		}
		if err != nil && status.Code(err) != codes.Unavailable && status.Code(err) != codes.DeadlineExceeded {
			return
		}

		remaining := time.Until(r.leaseDeadline())
		if remaining <= 0 {
			return
		}
		delay = min(renewLeaseRetryInterval, remaining/3)
	}
}

func (r *Incarnation) renewOnce(renewOnceCtx context.Context) (time.Time, error) {
	requestStartedAt := time.Now()
	leaseID := clientv3.LeaseID(r.leaseIDValue())
	runtime, err := r.etcd.Get(renewOnceCtx, etcdmodel.RuntimeKey(r.clusterID, r.runtimeID))
	if err != nil {
		return time.Time{}, fmt.Errorf("renew runtime lease: %w", status.Error(codes.Unavailable, "read runtime registration from etcd"))
	}
	if len(runtime.Kvs) == 0 {
		return time.Time{}, fmt.Errorf("renew runtime lease: %w", status.Error(codes.FailedPrecondition, "runtime lease no longer owns the registration"))
	}
	if len(runtime.Kvs) > 1 {
		return time.Time{}, fmt.Errorf("renew runtime lease: %w", status.Error(codes.Internal, "runtime registration lookup returned invalid state"))
	}
	registeredRuntime := runtime.Kvs[0]
	registeredRecord, err := etcdmodel.DecodeRuntimeRecord(registeredRuntime.Value)
	if err != nil || registeredRecord.ClusterID != r.clusterID || registeredRuntime.Lease == 0 {
		return time.Time{}, fmt.Errorf("renew runtime lease: %w", status.Error(codes.Internal, "runtime registration is invalid"))
	}
	if clientv3.LeaseID(registeredRuntime.Lease) != leaseID {
		return time.Time{}, fmt.Errorf("renew runtime lease: %w", status.Error(codes.FailedPrecondition, "runtime lease no longer owns the registration"))
	}
	lease, err := r.etcd.KeepAliveOnce(renewOnceCtx, leaseID)
	if errors.Is(err, rpctypes.ErrLeaseNotFound) {
		return time.Time{}, fmt.Errorf("renew runtime lease: %w", status.Error(codes.FailedPrecondition, "runtime lease has expired"))
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("renew runtime lease: %w", status.Error(codes.Unavailable, "renew runtime lease in etcd"))
	}
	if lease == nil || lease.ID != leaseID || lease.TTL <= 0 {
		return time.Time{}, fmt.Errorf("renew runtime lease: %w", status.Error(codes.Internal, "etcd returned an invalid lease renewal"))
	}
	return requestStartedAt.
		Add(time.Duration(lease.TTL) * time.Second).
		Add(-safetyMargin), nil
}

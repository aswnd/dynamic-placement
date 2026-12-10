package incarnation

import (
	"context"
	"fmt"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/etcdmodel"
	"prototype/internal/eventlog"
	"prototype/internal/retry"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// observeRelocationReady completes the source-monotonic downtime measurement
// when the relocated epoch, or a later failover successor, publishes its
// lease-bound readiness marker after object initialization. It deliberately
// does not hold the relocation RPC open: lazy target activation remains part
// of release-then-assign semantics.
func (r *Incarnation) observeRelocationReady(
	placement *nodev1.Placement,
	stage *eventlog.Stage,
	finalSequence uint64,
) {
	go func() {
		activatedEpoch, err := waitForReadyEpoch(
			r.fenceCtx,
			r.etcd,
			placement.GetObjectKind(),
			placement.GetObjectId(),
			placement.GetObjectEpoch(),
		)
		stage.End(err,
			"final_sequence", finalSequence,
			"committed_target_runtime_id", placement.GetRuntimeId(),
			"committed_target_cluster_id", placement.GetClusterId(),
			"committed_target_epoch", placement.GetObjectEpoch(),
			"activated_epoch", activatedEpoch,
		)
	}()
}

func waitForReadyEpoch(
	ctx context.Context,
	etcd *clientv3.Client,
	objectKind string,
	objectID, targetEpoch uint64,
) (uint64, error) {
	key := etcdmodel.ActivationReadyKey(objectKind, objectID)
	for {
		response, err := etcd.Get(ctx, key)
		if err != nil {
			if waitErr := retry.Wait(ctx, relocationRetryInitialBackoff); waitErr != nil {
				return 0, waitErr
			}
			continue
		}
		if len(response.Kvs) > 1 {
			return 0, fmt.Errorf("activation readiness lookup returned invalid state")
		}
		if len(response.Kvs) == 1 {
			ready, err := etcdmodel.DecodeActivationReadyRecord(response.Kvs[0])
			if err != nil {
				return 0, fmt.Errorf("activation readiness record is invalid: %w", err)
			}
			if ready.ObjectEpoch >= targetEpoch {
				return ready.ObjectEpoch, nil
			}
		}

		watch := etcd.Watch(ctx, key, clientv3.WithRev(response.Header.Revision+1))
		for watchResponse := range watch {
			if watchResponse.Canceled {
				break
			}
			for _, event := range watchResponse.Events {
				if event.Type != clientv3.EventTypePut {
					continue
				}
				ready, decodeErr := etcdmodel.DecodeActivationReadyRecord(event.Kv)
				if decodeErr != nil {
					return 0, fmt.Errorf("activation readiness record is invalid: %w", decodeErr)
				}
				if ready.ObjectEpoch >= targetEpoch {
					return ready.ObjectEpoch, nil
				}
			}
		}
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		if err := retry.Wait(ctx, relocationRetryInitialBackoff); err != nil {
			return 0, err
		}
	}
}

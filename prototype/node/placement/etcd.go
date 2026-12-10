package placement

import (
	"context"
	"errors"
	"math"
	"strings"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/etcdmodel"
	"prototype/internal/eventlog"
	"prototype/internal/retry"
	"prototype/node/placementpolicy"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// watchPlacements keeps cached placements coherent with etcd using one watch
// for the complete placement keyspace. Taking a linearizable snapshot before
// each watch and clearing the cache closes both the startup and reconnect
// races: a lookup is either covered by the snapshot or by the following watch.
func (c *Cache) watchPlacements() {
	prefix := etcdmodel.PlacementPrefix()
	for c.watchCtx.Err() == nil {
		state, err := c.etcd.Get(
			c.watchCtx,
			prefix,
			clientv3.WithPrefix(),
			clientv3.WithKeysOnly(),
		)
		c.clear()
		if err != nil {
			if retry.Wait(c.watchCtx, placementLookupInitialBackoff) != nil {
				return
			}
			continue
		}

		watch := c.etcd.Watch(c.watchCtx, prefix, clientv3.WithPrefix(), clientv3.WithRev(state.Header.Revision+1))
		for response := range watch {
			if response.Canceled {
				break
			}
			for _, event := range response.Events {
				objectKind, objectID, err := etcdmodel.ParsePlacementKey(string(event.Kv.Key))
				if err != nil {
					c.clear()
					continue
				}
				c.invalidate(placementKey{objectKind: objectKind, objectID: objectID})
			}
		}
		c.clear()
	}
}

func (c *Cache) waitForPlacementChange(ctx context.Context, key string, revision int64) error {
	watch := c.etcd.Watch(ctx, key, clientv3.WithRev(revision+1))
	for response := range watch {
		if response.Canceled {
			if ctx.Err() != nil {
				return status.FromContextError(ctx.Err()).Err()
			}
			// A compacted watch can be recovered by rereading current state.
			return nil
		}
		if len(response.Events) != 0 {
			return nil
		}
	}
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	return status.Error(codes.Unavailable, "watch draining placement in etcd")
}

func (c *Cache) getOrCreatePlacement(
	requestCtx context.Context,
	key placementKey,
	placementHintClusterID string,
) (*nodev1.Placement, error) {
	objKind := key.objectKind
	objID := key.objectID
	originClusterID := c.clusterID
	originRuntimeKey := etcdmodel.RuntimeKey(c.clusterID, c.runtimeID)

	objectKey := etcdmodel.ObjectKey(objKind, objID)
	placementKey := etcdmodel.PlacementKey(objKind, objID)

	for {
		state, err := c.etcd.Txn(requestCtx).Then(
			clientv3.OpGet(objectKey),
			clientv3.OpGet(placementKey),
		).Commit()
		if err != nil {
			return nil, status.Error(codes.Unavailable, "read object and placement from etcd")
		}
		if len(state.Responses) != 2 {
			return nil, status.Error(codes.Internal, "object and placement lookup returned invalid state")
		}

		objects := state.Responses[0].GetResponseRange().Kvs
		if len(objects) > 1 {
			return nil, status.Error(codes.Internal, "object lookup returned invalid state")
		}
		placements := state.Responses[1].GetResponseRange().Kvs
		if len(placements) > 1 {
			return nil, status.Error(codes.Internal, "placement lookup returned invalid state")
		}
		if len(placements) == 1 {
			placementKV := placements[0]
			record, err := etcdmodel.DecodePlacementRecord(placementKV)
			if err != nil {
				return nil, status.Error(codes.Internal, "placement record is invalid")
			}
			if record.Draining {
				if err := c.waitForPlacementChange(requestCtx, placementKey, placementKV.ModRevision); err != nil {
					return nil, err
				}
				continue
			}
			placementState, err := c.etcd.Txn(requestCtx).Then(
				clientv3.OpGet(etcdmodel.ObjectEpochKey(objKind, objID, record.ObjectEpoch)),
				clientv3.OpGet(etcdmodel.RuntimeKey(record.ClusterID, record.RuntimeID)),
			).Commit()
			if err != nil {
				return nil, status.Error(codes.Unavailable, "read placement object epoch and runtime from etcd")
			}
			if len(placementState.Responses) != 2 {
				return nil, status.Error(codes.Internal, "placement metadata lookup returned invalid state")
			}
			objectEpochs := placementState.Responses[0].GetResponseRange().Kvs
			if len(objectEpochs) != 1 {
				return nil, status.Error(codes.Internal, "placement object epoch is absent")
			}
			objectEpochRecord, err := etcdmodel.DecodeObjectEpochRecord(objectEpochs[0])
			if err != nil {
				return nil, status.Error(codes.Internal, "placement object epoch record is invalid")
			}
			if objectEpochRecord.RuntimeID != record.RuntimeID ||
				objectEpochRecord.RuntimeLeaseID != placementKV.Lease ||
				objectEpochRecord.ClusterID != record.ClusterID {
				return nil, status.Error(codes.Internal, "placement does not match its object epoch")
			}
			if objectEpochRecord.State != etcdmodel.ObjectEpochStateRecovering &&
				objectEpochRecord.State != etcdmodel.ObjectEpochStateActive {
				return nil, status.Error(codes.Internal, "placement object epoch is not live")
			}
			runtimes := placementState.Responses[1].GetResponseRange().Kvs
			if len(runtimes) != 1 || runtimes[0].Lease != placementKV.Lease {
				return nil, status.Error(codes.Unavailable, "placement runtime is absent")
			}
			runtimeRecord, err := etcdmodel.DecodeRuntimeRecord(runtimes[0].Value)
			if err != nil {
				return nil, status.Error(codes.Internal, "runtime record is invalid")
			}
			if runtimeRecord.ClusterID != record.ClusterID {
				return nil, status.Error(codes.Internal, "runtime record does not match its key")
			}
			leaseTTLSeconds, err := c.leaseTTL(requestCtx, placementKV.Lease)
			if err != nil {
				return nil, err
			}
			return newPlacement(
				objKind,
				objID,
				record,
				objectEpochRecord,
				runtimeRecord,
				placementKV.Lease,
				leaseTTLSeconds,
			)
		}

		creatingObject := len(objects) == 0
		objectRecord := etcdmodel.ObjectRecord{}
		comparisons := []clientv3.Cmp{clientv3.Compare(clientv3.Version(placementKey), "=", 0)}
		if creatingObject {
			comparisons = append(comparisons, clientv3.Compare(clientv3.Version(objectKey), "=", 0))
		} else {
			objectKV := objects[0]
			objectRecord, err = etcdmodel.DecodeObjectRecord(objectKV)
			if err != nil {
				return nil, status.Error(codes.Internal, "object record is invalid")
			}
			comparisons = append(comparisons, clientv3.Compare(clientv3.ModRevision(objectKey), "=", objectKV.ModRevision))
		}

		readOperations := make([]clientv3.Op, 0, 3)
		currentObjectEpochResponse := -1
		currentObjectEpochKey := ""
		if objectRecord.CurrentObjectEpoch != 0 {
			currentObjectEpochKey = etcdmodel.ObjectEpochKey(objKind, objID, objectRecord.CurrentObjectEpoch)
			currentObjectEpochResponse = len(readOperations)
			readOperations = append(readOperations, clientv3.OpGet(currentObjectEpochKey))
		}

		recoverySourceResponse := -1
		recoverySourceKey := ""
		if objectRecord.LatestActivatedObjectEpoch != 0 && objectRecord.LatestActivatedObjectEpoch != objectRecord.CurrentObjectEpoch {
			recoverySourceKey = etcdmodel.ObjectEpochKey(objKind, objID, objectRecord.LatestActivatedObjectEpoch)
			recoverySourceResponse = len(readOperations)
			readOperations = append(readOperations, clientv3.OpGet(recoverySourceKey))
		}

		runtimesResponse := len(readOperations)
		readOperations = append(readOperations, clientv3.OpGet(etcdmodel.RuntimePrefix(), clientv3.WithPrefix()))
		readState, err := c.etcd.Txn(requestCtx).Then(readOperations...).Commit()
		if err != nil {
			return nil, status.Error(codes.Unavailable, "read object epochs and runtimes from etcd")
		}

		var currentObjectEpochRecord etcdmodel.ObjectEpochRecord
		if currentObjectEpochResponse >= 0 {
			currentObjectEpochs := readState.Responses[currentObjectEpochResponse].GetResponseRange().Kvs
			if len(currentObjectEpochs) != 1 {
				return nil, status.Error(codes.Internal, "current object epoch record is absent")
			}
			currentObjectEpochRecord, err = etcdmodel.DecodeObjectEpochRecord(currentObjectEpochs[0])
			if err != nil {
				return nil, status.Error(codes.Internal, "current object epoch record is invalid")
			}
			comparisons = append(comparisons, clientv3.Compare(clientv3.ModRevision(currentObjectEpochKey), "=", currentObjectEpochs[0].ModRevision))
		}

		recoverySourceClusterID := ""
		var recoverySourceRecord etcdmodel.ObjectEpochRecord
		if objectRecord.LatestActivatedObjectEpoch != 0 {
			recoverySourceRecord = currentObjectEpochRecord
			if recoverySourceResponse >= 0 {
				recoverySources := readState.Responses[recoverySourceResponse].GetResponseRange().Kvs
				if len(recoverySources) != 1 {
					return nil, status.Error(codes.Internal, "latest activated object epoch record is absent")
				}
				recoverySourceRecord, err = etcdmodel.DecodeObjectEpochRecord(recoverySources[0])
				if err != nil {
					return nil, status.Error(codes.Internal, "latest activated object epoch record is invalid")
				}
				comparisons = append(comparisons, clientv3.Compare(clientv3.ModRevision(recoverySourceKey), "=", recoverySources[0].ModRevision))
			}
			if recoverySourceRecord.State != etcdmodel.ObjectEpochStateActive &&
				recoverySourceRecord.State != etcdmodel.ObjectEpochStateDone {
				return nil, status.Error(codes.Internal, "latest activated object epoch record was never active")
			}
			recoverySourceClusterID = recoverySourceRecord.ClusterID
		}

		runtimes := readState.Responses[runtimesResponse].GetResponseRange().Kvs
		if len(runtimes) == 0 {
			return nil, status.Error(codes.Unavailable, "no runtimes registered")
		}

		var runtimeKV *mvccpb.KeyValue
		if objectRecord.LatestActivatedObjectEpoch == 0 {
			runtimeKV, err = placementpolicy.SelectCreationRuntime(placementHintClusterID, originClusterID, originRuntimeKey, runtimes)
		} else {
			runtimeKV, err = placementpolicy.SelectFailoverRuntime(recoverySourceClusterID, originRuntimeKey, runtimes)
		}
		if err != nil {
			if errors.Is(err, placementpolicy.ErrNoEligibleRuntimes) {
				return nil, status.Error(codes.Unavailable, "no runtimes accept new placements")
			}
			return nil, status.Error(codes.Internal, "placement policy failed")
		}

		if runtimeKV.Lease <= 0 {
			return nil, status.Error(codes.Internal, "selected runtime has no lease")
		}
		runtimeRecord, err := etcdmodel.DecodeRuntimeRecord(runtimeKV.Value)
		if err != nil {
			return nil, status.Error(codes.Internal, "selected runtime record is invalid")
		}
		runtimeID := strings.TrimPrefix(string(runtimeKV.Key), etcdmodel.RuntimeClusterPrefix(runtimeRecord.ClusterID))
		if runtimeID == string(runtimeKV.Key) || runtimeID == "" || strings.Contains(runtimeID, "/") {
			return nil, status.Error(codes.Internal, "selected runtime key is invalid")
		}

		if objectRecord.CurrentObjectEpoch >= uint64(math.MaxInt64)-1 {
			return nil, status.Error(codes.ResourceExhausted, "object epoch exhausted")
		}
		previousObjectEpoch := objectRecord.CurrentObjectEpoch
		failedObjectEpochRecord := currentObjectEpochRecord
		newObjectEpoch := objectRecord.CurrentObjectEpoch + 1
		newObjectEpochKey := etcdmodel.ObjectEpochKey(objKind, objID, newObjectEpoch)
		newObjectEpochRecord := etcdmodel.ObjectEpochRecord{
			RuntimeID:                 runtimeID,
			RuntimeLeaseID:            runtimeKV.Lease,
			ClusterID:                 runtimeRecord.ClusterID,
			RecoverySourceObjectEpoch: objectRecord.LatestActivatedObjectEpoch,
			RecoverySourceClusterID:   recoverySourceClusterID,
			State:                     etcdmodel.ObjectEpochStateRecovering,
		}
		placementRecord := etcdmodel.PlacementRecord{
			RuntimeID:   runtimeID,
			ClusterID:   runtimeRecord.ClusterID,
			ObjectEpoch: newObjectEpoch,
		}
		objectRecord.CurrentObjectEpoch = newObjectEpoch
		encodedObjectEpoch, err := etcdmodel.EncodeObjectEpochRecord(newObjectEpochRecord)
		if err != nil {
			return nil, status.Error(codes.Internal, "encode object epoch record")
		}
		encodedObject, err := etcdmodel.EncodeObjectRecord(objectRecord)
		if err != nil {
			return nil, status.Error(codes.Internal, "encode object record")
		}
		encodedPlacement, err := etcdmodel.EncodePlacementRecord(placementRecord)
		if err != nil {
			return nil, status.Error(codes.Internal, "encode placement record")
		}

		comparisons = append(comparisons,
			clientv3.Compare(clientv3.Version(newObjectEpochKey), "=", 0),
			clientv3.Compare(clientv3.ModRevision(string(runtimeKV.Key)), "=", runtimeKV.ModRevision),
			clientv3.Compare(clientv3.LeaseValue(string(runtimeKV.Key)), "=", runtimeKV.Lease),
		)
		operations := []clientv3.Op{
			clientv3.OpPut(newObjectEpochKey, encodedObjectEpoch),
			clientv3.OpPut(objectKey, encodedObject),
			clientv3.OpPut(
				placementKey,
				encodedPlacement,
				clientv3.WithLease(clientv3.LeaseID(runtimeKV.Lease)),
			),
		}
		if currentObjectEpochRecord.State == etcdmodel.ObjectEpochStateRecovering {
			currentObjectEpochRecord.State = etcdmodel.ObjectEpochStateAbandoned
			encodedCurrentObjectEpoch, err := etcdmodel.EncodeObjectEpochRecord(currentObjectEpochRecord)
			if err != nil {
				return nil, status.Error(codes.Internal, "encode previous object epoch record")
			}
			operations = append([]clientv3.Op{
				clientv3.OpPut(currentObjectEpochKey, encodedCurrentObjectEpoch),
			}, operations...)
		}

		transaction, err := c.etcd.Txn(requestCtx).
			If(comparisons...).
			Then(operations...).
			Commit()
		if err != nil {
			return nil, status.Error(codes.Unavailable, "write placement to etcd")
		}
		if transaction.Succeeded {
			if objectRecord.LatestActivatedObjectEpoch != 0 {
				recoveryID := eventlog.RecoveryID(objKind, objID, newObjectEpoch)
				eventlog.Emit("failure_detected",
					"recovery_id", recoveryID,
					"object_kind", objKind,
					"object_id", objID,
					"failed_object_epoch", previousObjectEpoch,
					"failed_runtime_id", failedObjectEpochRecord.RuntimeID,
					"failed_cluster_id", failedObjectEpochRecord.ClusterID,
					"object_epoch_state", string(failedObjectEpochRecord.State),
					"reason", "placement_lease_absent",
				)
				eventlog.Emit("placement_reassigned",
					"recovery_id", recoveryID,
					"object_kind", objKind,
					"object_id", objID,
					"source_runtime_id", failedObjectEpochRecord.RuntimeID,
					"source_cluster_id", failedObjectEpochRecord.ClusterID,
					"source_object_epoch", previousObjectEpoch,
					"recovery_source_runtime_id", recoverySourceRecord.RuntimeID,
					"recovery_source_cluster_id", recoverySourceRecord.ClusterID,
					"recovery_source_object_epoch", objectRecord.LatestActivatedObjectEpoch,
					"target_runtime_id", runtimeID,
					"target_cluster_id", runtimeRecord.ClusterID,
					"target_object_epoch", newObjectEpoch,
					"reason", "placement_lease_absent",
				)
			}
			leaseTTLSeconds, err := c.leaseTTL(requestCtx, runtimeKV.Lease)
			if err != nil {
				return nil, err
			}
			return newPlacement(
				objKind,
				objID,
				placementRecord,
				newObjectEpochRecord,
				runtimeRecord,
				runtimeKV.Lease,
				leaseTTLSeconds,
			)
		}
	}
}

func (c *Cache) leaseTTL(ctx context.Context, leaseID int64) (int64, error) {
	lease, err := c.etcd.TimeToLive(ctx, clientv3.LeaseID(leaseID))
	if err != nil || lease.TTL <= 0 {
		return 0, status.Error(codes.Unavailable, "read placement lease TTL from etcd")
	}
	return lease.TTL, nil
}

func newPlacement(
	objectKind string,
	objectID uint64,
	record etcdmodel.PlacementRecord,
	objectEpochRecord etcdmodel.ObjectEpochRecord,
	runtimeRecord etcdmodel.RuntimeRecord,
	leaseID int64,
	leaseTTLSeconds int64,
) (*nodev1.Placement, error) {
	if leaseID <= 0 || leaseTTLSeconds <= 0 || objectEpochRecord.RuntimeLeaseID != leaseID {
		return nil, status.Error(codes.Internal, "placement has an invalid lease")
	}
	return &nodev1.Placement{
		RuntimeId:                 record.RuntimeID,
		ObjectEpoch:               record.ObjectEpoch,
		LeaseId:                   leaseID,
		ClusterId:                 runtimeRecord.ClusterID,
		RuntimeAddress:            runtimeRecord.RuntimeAddress,
		RecoverySourceObjectEpoch: objectEpochRecord.RecoverySourceObjectEpoch,
		RecoverySourceClusterId:   objectEpochRecord.RecoverySourceClusterID,
		ObjectKind:                objectKind,
		ObjectId:                  objectID,
		LeaseTtlSeconds:           leaseTTLSeconds,
	}, nil
}

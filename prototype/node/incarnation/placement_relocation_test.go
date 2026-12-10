package incarnation

import (
	"testing"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/etcdmodel"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRelocationCommittedAcceptsActivatedSuccessor(t *testing.T) {
	source := &nodev1.Placement{
		RuntimeId: "RT-source", ClusterId: "eu", LeaseId: 10,
		ObjectKind: "counter", ObjectId: 7, ObjectEpoch: 3,
	}
	objects := []*mvccpb.KeyValue{encodedObjectKV(t, etcdmodel.ObjectRecord{
		CurrentObjectEpoch: 4, LatestActivatedObjectEpoch: 4,
	})}
	sources := []*mvccpb.KeyValue{encodedEpochKV(t, etcdmodel.ObjectEpochRecord{
		RuntimeID: "RT-source", RuntimeLeaseID: 10, ClusterID: "eu",
		State: etcdmodel.ObjectEpochStateDone, FinalSequence: 9,
	})}
	targets := []*mvccpb.KeyValue{encodedEpochKV(t, etcdmodel.ObjectEpochRecord{
		RuntimeID: "RT-target", RuntimeLeaseID: 20, ClusterID: "us",
		RecoverySourceObjectEpoch: 3, RecoverySourceClusterID: "eu",
		State: etcdmodel.ObjectEpochStateActive,
	})}
	placements := []*mvccpb.KeyValue{encodedPlacementKV(t, 20, etcdmodel.PlacementRecord{
		RuntimeID: "RT-target", ClusterID: "us", ObjectEpoch: 4,
	})}

	if !relocationCommitted(objects, sources, targets, placements, source, 9) {
		t.Fatal("relocationCommitted() rejected an already-active committed successor")
	}
}

func TestRelocationCommittedRejectsDifferentFinalSequence(t *testing.T) {
	source := &nodev1.Placement{
		RuntimeId: "RT-source", ClusterId: "eu", LeaseId: 10,
		ObjectKind: "counter", ObjectId: 7, ObjectEpoch: 3,
	}
	objects := []*mvccpb.KeyValue{encodedObjectKV(t, etcdmodel.ObjectRecord{
		CurrentObjectEpoch: 4, LatestActivatedObjectEpoch: 3,
	})}
	sources := []*mvccpb.KeyValue{encodedEpochKV(t, etcdmodel.ObjectEpochRecord{
		RuntimeID: "RT-source", RuntimeLeaseID: 10, ClusterID: "eu",
		State: etcdmodel.ObjectEpochStateDone, FinalSequence: 8,
	})}
	targets := []*mvccpb.KeyValue{encodedEpochKV(t, etcdmodel.ObjectEpochRecord{
		RuntimeID: "RT-target", RuntimeLeaseID: 20, ClusterID: "us",
		RecoverySourceObjectEpoch: 3, RecoverySourceClusterID: "eu",
		State: etcdmodel.ObjectEpochStateRecovering,
	})}
	placements := []*mvccpb.KeyValue{encodedPlacementKV(t, 20, etcdmodel.PlacementRecord{
		RuntimeID: "RT-target", ClusterID: "us", ObjectEpoch: 4,
	})}

	if relocationCommitted(objects, sources, targets, placements, source, 9) {
		t.Fatal("relocationCommitted() accepted a changed final sequence")
	}
}

func TestFindRuntimeRequiresMatchingLiveSourceIncarnation(t *testing.T) {
	source := encodedRuntimeKV(t, "/prototype/runtime/eu/RT-source", 10, etcdmodel.RuntimeRecord{
		RuntimeAddress: "dns:///source:9090", ClusterID: "eu",
	})
	otherLease := encodedRuntimeKV(t, "/prototype/runtime/eu/RT-source", 11, etcdmodel.RuntimeRecord{
		RuntimeAddress: "dns:///source:9090", ClusterID: "eu",
	})
	disabled := encodedRuntimeKV(t, "/prototype/runtime/eu/RT-disabled", 12, etcdmodel.RuntimeRecord{
		RuntimeAddress: "dns:///disabled:9090", ClusterID: "eu", PlacementDisabled: true,
	})

	if got := findRuntime([]*mvccpb.KeyValue{otherLease, disabled, source}, string(source.Key), 10); got != source {
		t.Fatalf("findRuntime() = %v, want matching source", got)
	}
	if got := findRuntime([]*mvccpb.KeyValue{otherLease}, string(source.Key), 10); got != nil {
		t.Fatalf("findRuntime() accepted another lease: %v", got)
	}
	if got := findRuntime([]*mvccpb.KeyValue{disabled}, string(disabled.Key), 12); got != nil {
		t.Fatalf("findRuntime() accepted disabled runtime: %v", got)
	}
}

func TestReleaseCommitSelectsFromCurrentRuntimeSnapshot(t *testing.T) {
	sourceKey := etcdmodel.RuntimeKey("eu", "RT-source")
	source := encodedRuntimeKV(t, sourceKey, 10, etcdmodel.RuntimeRecord{
		RuntimeAddress: "dns:///source:9090", ClusterID: "eu",
	})
	replacement := encodedRuntimeKV(t, etcdmodel.RuntimeKey("us", "RT-replacement"), 30, etcdmodel.RuntimeRecord{
		RuntimeAddress: "dns:///replacement:9090", ClusterID: "us",
	})

	got, err := selectRelocationCommitRuntime("us", sourceKey, 10, nil,
		[]*mvccpb.KeyValue{source, replacement})
	if err != nil {
		t.Fatal(err)
	}
	if got != replacement {
		t.Fatalf("commit target = %q, want current replacement %q", got.Key, replacement.Key)
	}
}

func TestReleaseCommitFallsBackToSourceWhenTargetsDisappear(t *testing.T) {
	sourceKey := etcdmodel.RuntimeKey("eu", "RT-source")
	source := encodedRuntimeKV(t, sourceKey, 10, etcdmodel.RuntimeRecord{
		RuntimeAddress: "dns:///source:9090", ClusterID: "eu",
	})

	got, err := selectRelocationCommitRuntime("us", sourceKey, 10, nil, []*mvccpb.KeyValue{source})
	if err != nil {
		t.Fatal(err)
	}
	if got != source {
		t.Fatalf("commit target = %q, want source fallback %q", got.Key, source.Key)
	}
}

func TestPrecopyCommitFallsBackWhenPreparedTargetDisappears(t *testing.T) {
	sourceKey := etcdmodel.RuntimeKey("eu", "RT-source")
	source := encodedRuntimeKV(t, sourceKey, 10, etcdmodel.RuntimeRecord{
		RuntimeAddress: "dns:///source:9090", ClusterID: "eu",
	})
	prepared := &nodev1.Placement{
		RuntimeId: "RT-prepared", ClusterId: "us", LeaseId: 20,
	}

	got, err := selectRelocationCommitRuntime("us", sourceKey, 10, prepared, []*mvccpb.KeyValue{source})
	if err != nil {
		t.Fatal(err)
	}
	if got != source {
		t.Fatalf("commit target = %q, want source fallback %q", got.Key, source.Key)
	}
}

func TestCommitFailsWhenSourceFallbackIncarnationIsGone(t *testing.T) {
	sourceKey := etcdmodel.RuntimeKey("eu", "RT-source")

	_, err := selectRelocationCommitRuntime("us", sourceKey, 10, nil, nil)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("commit error code = %s, want %s", status.Code(err), codes.FailedPrecondition)
	}
}

func encodedObjectKV(t *testing.T, record etcdmodel.ObjectRecord) *mvccpb.KeyValue {
	t.Helper()
	encoded, err := etcdmodel.EncodeObjectRecord(record)
	if err != nil {
		t.Fatalf("EncodeObjectRecord() error = %v", err)
	}
	return &mvccpb.KeyValue{Value: []byte(encoded)}
}

func encodedEpochKV(t *testing.T, record etcdmodel.ObjectEpochRecord) *mvccpb.KeyValue {
	t.Helper()
	encoded, err := etcdmodel.EncodeObjectEpochRecord(record)
	if err != nil {
		t.Fatalf("EncodeObjectEpochRecord() error = %v", err)
	}
	return &mvccpb.KeyValue{Value: []byte(encoded)}
}

func encodedPlacementKV(t *testing.T, lease int64, record etcdmodel.PlacementRecord) *mvccpb.KeyValue {
	t.Helper()
	encoded, err := etcdmodel.EncodePlacementRecord(record)
	if err != nil {
		t.Fatalf("EncodePlacementRecord() error = %v", err)
	}
	return &mvccpb.KeyValue{Value: []byte(encoded), Lease: lease}
}

func encodedRuntimeKV(t *testing.T, key string, lease int64, record etcdmodel.RuntimeRecord) *mvccpb.KeyValue {
	t.Helper()
	encoded, err := etcdmodel.EncodeRuntimeRecord(record)
	if err != nil {
		t.Fatalf("EncodeRuntimeRecord() error = %v", err)
	}
	return &mvccpb.KeyValue{Key: []byte(key), Value: []byte(encoded), Lease: lease}
}

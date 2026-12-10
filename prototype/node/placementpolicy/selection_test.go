package placementpolicy

import (
	"errors"
	"testing"

	"prototype/internal/etcdmodel"

	"go.etcd.io/etcd/api/v3/mvccpb"
)

func TestSelectCreationRuntimePrefersOriginRuntimeWithoutHint(t *testing.T) {
	origin := runtimeKV(t, "eu", "RT-origin")
	runtimes := []*mvccpb.KeyValue{
		runtimeKV(t, "eu", "RT-peer"),
		origin,
	}

	got, err := SelectCreationRuntime("", "eu", string(origin.Key), runtimes)
	if err != nil {
		t.Fatalf("SelectCreationRuntime() error = %v", err)
	}
	if got != origin {
		t.Fatalf("SelectCreationRuntime() selected %q, want origin runtime %q", got.Key, origin.Key)
	}
}

func TestSelectCreationRuntimeHintTakesPrecedenceOverOriginRuntime(t *testing.T) {
	origin := runtimeKV(t, "eu", "RT-origin")
	hinted := runtimeKV(t, "us", "RT-hinted")
	runtimes := []*mvccpb.KeyValue{origin, hinted}

	got, err := SelectCreationRuntime("us", "eu", string(origin.Key), runtimes)
	if err != nil {
		t.Fatalf("SelectCreationRuntime() error = %v", err)
	}
	if got != hinted {
		t.Fatalf("SelectCreationRuntime() selected %q, want hinted runtime %q", got.Key, hinted.Key)
	}
}

func TestSelectCreationRuntimePrefersOriginRuntimeWithinHintedCluster(t *testing.T) {
	origin := runtimeKV(t, "eu", "RT-origin")
	runtimes := []*mvccpb.KeyValue{
		runtimeKV(t, "eu", "RT-peer"),
		origin,
	}

	got, err := SelectCreationRuntime("eu", "eu", string(origin.Key), runtimes)
	if err != nil {
		t.Fatalf("SelectCreationRuntime() error = %v", err)
	}
	if got != origin {
		t.Fatalf("SelectCreationRuntime() selected %q, want origin runtime %q", got.Key, origin.Key)
	}
}

func TestSelectFailoverRuntimePrefersPreviousClusterOverOriginRuntime(t *testing.T) {
	origin := runtimeKV(t, "eu", "RT-origin")
	previousClusterRuntime := runtimeKV(t, "us", "RT-previous-cluster")
	runtimes := []*mvccpb.KeyValue{previousClusterRuntime, origin}

	got, err := SelectFailoverRuntime("us", string(origin.Key), runtimes)
	if err != nil {
		t.Fatalf("SelectFailoverRuntime() error = %v", err)
	}
	if got != previousClusterRuntime {
		t.Fatalf("SelectFailoverRuntime() selected %q, want previous-cluster runtime %q", got.Key, previousClusterRuntime.Key)
	}
}

func TestSelectFailoverRuntimePrefersOriginRuntimeWithinPreviousCluster(t *testing.T) {
	origin := runtimeKV(t, "eu", "RT-origin")
	runtimes := []*mvccpb.KeyValue{
		runtimeKV(t, "eu", "RT-peer"),
		origin,
	}

	got, err := SelectFailoverRuntime("eu", string(origin.Key), runtimes)
	if err != nil {
		t.Fatalf("SelectFailoverRuntime() error = %v", err)
	}
	if got != origin {
		t.Fatalf("SelectFailoverRuntime() selected %q, want origin runtime %q", got.Key, origin.Key)
	}
}

func TestSelectCreationRuntimeSkipsDisabledPreferredRuntime(t *testing.T) {
	disabled := runtimeKV(t, "eu", "RT-disabled")
	disableRuntimeKV(t, disabled)
	eligible := runtimeKV(t, "us", "RT-eligible")

	got, err := SelectCreationRuntime("", "eu", string(disabled.Key), []*mvccpb.KeyValue{disabled, eligible})
	if err != nil {
		t.Fatalf("SelectCreationRuntime() error = %v", err)
	}
	if got != eligible {
		t.Fatalf("SelectCreationRuntime() selected %q, want eligible runtime %q", got.Key, eligible.Key)
	}
}

func TestSelectFailoverRuntimeReturnsNoEligibleRuntimesWhenAllDisabled(t *testing.T) {
	disabled := runtimeKV(t, "eu", "RT-disabled")
	disableRuntimeKV(t, disabled)

	_, err := SelectFailoverRuntime("eu", string(disabled.Key), []*mvccpb.KeyValue{disabled})
	if !errors.Is(err, ErrNoEligibleRuntimes) {
		t.Fatalf("SelectFailoverRuntime() error = %v, want %v", err, ErrNoEligibleRuntimes)
	}
}

func TestSelectRelocationRuntimeExcludesSource(t *testing.T) {
	source := runtimeKV(t, "eu", "RT-source")
	peer := runtimeKV(t, "eu", "RT-peer")
	target := runtimeKV(t, "us", "RT-target")

	got, err := SelectRelocationRuntime("eu", string(source.Key), []*mvccpb.KeyValue{source, target, peer})
	if err != nil {
		t.Fatalf("SelectRelocationRuntime() error = %v", err)
	}
	if got != peer {
		t.Fatalf("SelectRelocationRuntime() selected %q, want %q", got.Key, peer.Key)
	}
}

func TestSelectRelocationRuntimeRequiresExactTargetCluster(t *testing.T) {
	source := runtimeKV(t, "eu", "RT-source")
	other := runtimeKV(t, "us", "RT-other")

	_, err := SelectRelocationRuntime("eu", string(source.Key), []*mvccpb.KeyValue{source, other})
	if !errors.Is(err, ErrNoEligibleRuntimes) {
		t.Fatalf("SelectRelocationRuntime() error = %v, want %v", err, ErrNoEligibleRuntimes)
	}
}

func TestSelectRelocationRuntimeRequiresAnotherEligibleRuntime(t *testing.T) {
	source := runtimeKV(t, "eu", "RT-source")

	_, err := SelectRelocationRuntime("eu", string(source.Key), []*mvccpb.KeyValue{source})
	if !errors.Is(err, ErrNoEligibleRuntimes) {
		t.Fatalf("SelectRelocationRuntime() error = %v, want %v", err, ErrNoEligibleRuntimes)
	}
}

func runtimeKV(t *testing.T, clusterID, runtimeID string) *mvccpb.KeyValue {
	t.Helper()
	value, err := etcdmodel.EncodeRuntimeRecord(etcdmodel.RuntimeRecord{
		RuntimeAddress: "dns:///" + runtimeID + ":9090",
		ClusterID:      clusterID,
	})
	if err != nil {
		t.Fatalf("EncodeRuntimeRecord() error = %v", err)
	}
	return &mvccpb.KeyValue{
		Key:   []byte(etcdmodel.RuntimeKey(clusterID, runtimeID)),
		Value: []byte(value),
		Lease: 1,
	}
}

func disableRuntimeKV(t *testing.T, runtime *mvccpb.KeyValue) {
	t.Helper()
	record, err := etcdmodel.DecodeRuntimeRecord(runtime.Value)
	if err != nil {
		t.Fatalf("DecodeRuntimeRecord() error = %v", err)
	}
	record.PlacementDisabled = true
	value, err := etcdmodel.EncodeRuntimeRecord(record)
	if err != nil {
		t.Fatalf("EncodeRuntimeRecord() error = %v", err)
	}
	runtime.Value = []byte(value)
}

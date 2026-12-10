package etcdmodel

import (
	"testing"

	"go.etcd.io/etcd/api/v3/mvccpb"
)

func TestPlacementRecordDefaultsToRoutingEnabled(t *testing.T) {
	record, err := DecodePlacementRecord(&mvccpb.KeyValue{
		Lease: 1,
		Value: []byte(`{"runtime_id":"RT-1","cluster_id":"eu","object_epoch":2}`),
	})
	if err != nil {
		t.Fatalf("DecodePlacementRecord() error = %v", err)
	}
	if record.Draining {
		t.Fatal("placement without draining decoded as draining")
	}
}

func TestPlacementRecordRoundTripsDraining(t *testing.T) {
	encoded, err := EncodePlacementRecord(PlacementRecord{
		RuntimeID: "RT-1", ClusterID: "eu", ObjectEpoch: 2, Draining: true,
	})
	if err != nil {
		t.Fatalf("EncodePlacementRecord() error = %v", err)
	}
	record, err := DecodePlacementRecord(&mvccpb.KeyValue{Lease: 1, Value: []byte(encoded)})
	if err != nil {
		t.Fatalf("DecodePlacementRecord() error = %v", err)
	}
	if !record.Draining {
		t.Fatal("draining was not preserved")
	}
}

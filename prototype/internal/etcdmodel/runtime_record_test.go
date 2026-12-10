package etcdmodel

import "testing"

func TestDecodeRuntimeRecordDefaultsToAcceptingPlacements(t *testing.T) {
	record, err := DecodeRuntimeRecord([]byte(`{"runtime_address":"dns:///runtime:9090","cluster_id":"eu"}`))
	if err != nil {
		t.Fatalf("DecodeRuntimeRecord() error = %v", err)
	}
	if record.PlacementDisabled {
		t.Fatal("runtime without placement_disabled decoded as disabled")
	}
}

func TestRuntimeRecordRoundTripsPlacementDisabled(t *testing.T) {
	encoded, err := EncodeRuntimeRecord(RuntimeRecord{
		RuntimeAddress:    "dns:///runtime:9090",
		ClusterID:         "eu",
		PlacementDisabled: true,
	})
	if err != nil {
		t.Fatalf("EncodeRuntimeRecord() error = %v", err)
	}
	record, err := DecodeRuntimeRecord([]byte(encoded))
	if err != nil {
		t.Fatalf("DecodeRuntimeRecord() error = %v", err)
	}
	if !record.PlacementDisabled {
		t.Fatal("placement_disabled was not preserved")
	}
}

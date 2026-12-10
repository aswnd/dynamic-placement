package etcdmodel

import (
	"testing"

	"go.etcd.io/etcd/api/v3/mvccpb"
)

func TestActivationReadyRecordRoundTrip(t *testing.T) {
	want := ActivationReadyRecord{
		RuntimeID: "RT-US-1", ClusterID: "us", ObjectEpoch: 3, RuntimeLease: 42,
	}
	encoded, err := EncodeActivationReadyRecord(want)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeActivationReadyRecord(&mvccpb.KeyValue{Value: []byte(encoded), Lease: 42})
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("decoded record = %+v, want %+v", got, want)
	}
}

func TestDecodeActivationReadyRecordRejectsLeaseMismatch(t *testing.T) {
	encoded, err := EncodeActivationReadyRecord(ActivationReadyRecord{
		RuntimeID: "RT-US-1", ClusterID: "us", ObjectEpoch: 3, RuntimeLease: 42,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeActivationReadyRecord(&mvccpb.KeyValue{Value: []byte(encoded), Lease: 43}); err == nil {
		t.Fatal("DecodeActivationReadyRecord() accepted a mismatched lease")
	}
}

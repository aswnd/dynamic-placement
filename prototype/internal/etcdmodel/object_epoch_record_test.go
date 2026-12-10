package etcdmodel

import (
	"strings"
	"testing"

	"go.etcd.io/etcd/api/v3/mvccpb"
)

func TestDecodeObjectEpochRecordRequiresIncarnationLease(t *testing.T) {
	encoded, err := EncodeObjectEpochRecord(ObjectEpochRecord{
		RuntimeID: "RT-1",
		ClusterID: "eu",
		State:     ObjectEpochStateRecovering,
	})
	if err != nil {
		t.Fatalf("EncodeObjectEpochRecord() error = %v", err)
	}

	_, err = DecodeObjectEpochRecord(&mvccpb.KeyValue{Value: []byte(encoded)})
	if err == nil {
		t.Fatal("DecodeObjectEpochRecord() accepted an epoch without an incarnation lease")
	}
}

func TestDecodeObjectEpochRecordPreservesIncarnationLease(t *testing.T) {
	encoded, err := EncodeObjectEpochRecord(ObjectEpochRecord{
		RuntimeID:      "RT-1",
		RuntimeLeaseID: 123,
		ClusterID:      "eu",
		State:          ObjectEpochStateRecovering,
	})
	if err != nil {
		t.Fatalf("EncodeObjectEpochRecord() error = %v", err)
	}

	record, err := DecodeObjectEpochRecord(&mvccpb.KeyValue{Value: []byte(encoded)})
	if err != nil {
		t.Fatalf("DecodeObjectEpochRecord() error = %v", err)
	}
	if record.RuntimeLeaseID != 123 {
		t.Fatalf("RuntimeLeaseID = %d, want 123", record.RuntimeLeaseID)
	}
}

func TestDecodeObjectEpochRecordAcceptsDoneAtSequenceZero(t *testing.T) {
	encoded, err := EncodeObjectEpochRecord(ObjectEpochRecord{
		RuntimeID:      "RT-1",
		RuntimeLeaseID: 123,
		ClusterID:      "eu",
		State:          ObjectEpochStateDone,
		FinalSequence:  0,
	})
	if err != nil {
		t.Fatalf("EncodeObjectEpochRecord() error = %v", err)
	}
	record, err := DecodeObjectEpochRecord(&mvccpb.KeyValue{Value: []byte(encoded)})
	if err != nil {
		t.Fatalf("DecodeObjectEpochRecord() error = %v", err)
	}
	if record.State != ObjectEpochStateDone || record.FinalSequence != 0 {
		t.Fatalf("DecodeObjectEpochRecord() = state %q sequence %d, want done at zero", record.State, record.FinalSequence)
	}
}

func TestDecodeObjectEpochRecordRejectsFinalSequenceBeforeDone(t *testing.T) {
	encoded, err := EncodeObjectEpochRecord(ObjectEpochRecord{
		RuntimeID:      "RT-1",
		RuntimeLeaseID: 123,
		ClusterID:      "eu",
		State:          ObjectEpochStateActive,
		FinalSequence:  4,
	})
	if err != nil {
		t.Fatalf("EncodeObjectEpochRecord() error = %v", err)
	}
	_, err = DecodeObjectEpochRecord(&mvccpb.KeyValue{Value: []byte(encoded)})
	if err == nil || !strings.Contains(err.Error(), "non-done") {
		t.Fatalf("DecodeObjectEpochRecord() error = %v, want non-done final sequence error", err)
	}
}

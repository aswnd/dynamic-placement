package etcdmodel

import (
	"encoding/json"
	"errors"
	"math"
	"strconv"

	"go.etcd.io/etcd/api/v3/mvccpb"
)

func ActivationReadyPrefix() string {
	return etcdPrefix + "/activation-ready/"
}

func ActivationReadyKey(kind string, id uint64) string {
	return ActivationReadyPrefix() + kind + "/" + strconv.FormatUint(id, 10)
}

type ActivationReadyRecord struct {
	RuntimeID    string `json:"runtime_id"`
	ClusterID    string `json:"cluster_id"`
	ObjectEpoch  uint64 `json:"object_epoch"`
	RuntimeLease int64  `json:"runtime_lease_id"`
}

func EncodeActivationReadyRecord(record ActivationReadyRecord) (string, error) {
	if record.RuntimeID == "" || record.ClusterID == "" || record.ObjectEpoch == 0 ||
		record.ObjectEpoch >= uint64(math.MaxInt64) || record.RuntimeLease <= 0 {
		return "", errors.New("activation readiness record is invalid")
	}
	value, err := json.Marshal(record)
	if err != nil {
		return "", err
	}
	return string(value), nil
}

func DecodeActivationReadyRecord(kv *mvccpb.KeyValue) (ActivationReadyRecord, error) {
	var record ActivationReadyRecord
	if kv == nil || kv.Lease <= 0 {
		return record, errors.New("activation readiness record has no lease")
	}
	if err := json.Unmarshal(kv.Value, &record); err != nil {
		return ActivationReadyRecord{}, err
	}
	if record.RuntimeID == "" || record.ClusterID == "" || record.ObjectEpoch == 0 ||
		record.ObjectEpoch >= uint64(math.MaxInt64) || record.RuntimeLease != kv.Lease {
		return ActivationReadyRecord{}, errors.New("activation readiness record is invalid")
	}
	return record, nil
}

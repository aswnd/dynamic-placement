package etcdmodel

import (
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"

	"go.etcd.io/etcd/api/v3/mvccpb"
)

type ObjectEpochState string

const (
	ObjectEpochStateRecovering ObjectEpochState = "OBJECT_EPOCH_STATE_RECOVERING"
	ObjectEpochStateActive     ObjectEpochState = "OBJECT_EPOCH_STATE_ACTIVE"
	ObjectEpochStateDone       ObjectEpochState = "OBJECT_EPOCH_STATE_DONE"
	ObjectEpochStateAbandoned  ObjectEpochState = "OBJECT_EPOCH_STATE_ABANDONED"
)

func ObjectEpochPrefix(kind string, id uint64) string {
	return ObjectKey(kind, id) + "/object-epochs/"
}

func ObjectEpochKey(kind string, id, objectEpoch uint64) string {
	return ObjectEpochPrefix(kind, id) + strconv.FormatUint(objectEpoch, 10)
}

func ParseObjectEpochKey(key string) (string, uint64, uint64, error) {
	remainder := strings.TrimPrefix(key, ObjectPrefix())
	parts := strings.Split(remainder, "/")
	if remainder == key || len(parts) != 4 || parts[0] == "" || parts[2] != "object-epochs" {
		return "", 0, 0, errors.New("invalid object epoch key")
	}
	objectID, err := strconv.ParseUint(parts[1], 10, 64)
	if err != nil {
		return "", 0, 0, errors.New("invalid object epoch key")
	}
	objectEpoch, err := strconv.ParseUint(parts[3], 10, 64)
	if err != nil || objectEpoch == 0 {
		return "", 0, 0, errors.New("invalid object epoch key")
	}
	return parts[0], objectID, objectEpoch, nil
}

type ObjectEpochRecord struct {
	RuntimeID                 string           `json:"runtime_id"`
	RuntimeLeaseID            int64            `json:"runtime_lease_id"`
	ClusterID                 string           `json:"cluster_id"`
	RecoverySourceObjectEpoch uint64           `json:"recovery_source_object_epoch"`
	RecoverySourceClusterID   string           `json:"recovery_source_cluster_id"`
	State                     ObjectEpochState `json:"state"`
	FinalSequence             uint64           `json:"final_sequence"`
}

func EncodeObjectEpochRecord(record ObjectEpochRecord) (string, error) {
	value, err := json.Marshal(record)
	if err != nil {
		return "", err
	}
	return string(value), nil
}

func DecodeObjectEpochRecord(kv *mvccpb.KeyValue) (ObjectEpochRecord, error) {
	var record ObjectEpochRecord
	if err := json.Unmarshal(kv.Value, &record); err != nil {
		return ObjectEpochRecord{}, err
	}
	if kv.Lease != 0 {
		return ObjectEpochRecord{}, errors.New("object epoch record has a lease")
	}
	if record.RecoverySourceObjectEpoch >= uint64(math.MaxInt64) {
		return ObjectEpochRecord{}, errors.New("object epoch exhausted")
	}
	if record.RuntimeID == "" || record.RuntimeLeaseID <= 0 || record.ClusterID == "" {
		return ObjectEpochRecord{}, errors.New("object epoch record has missing assignment")
	}
	if (record.RecoverySourceObjectEpoch == 0) != (record.RecoverySourceClusterID == "") {
		return ObjectEpochRecord{}, errors.New("recovery source object epoch and cluster must be set together")
	}
	switch record.State {
	case ObjectEpochStateRecovering, ObjectEpochStateActive, ObjectEpochStateAbandoned:
		if record.FinalSequence != 0 {
			return ObjectEpochRecord{}, errors.New("non-done object epoch has a final sequence")
		}
	case ObjectEpochStateDone:
	default:
		return ObjectEpochRecord{}, errors.New("object epoch record has invalid state")
	}
	return record, nil
}

package etcdmodel

import (
	"encoding/json"
	"errors"
	"math"
	"strconv"

	"go.etcd.io/etcd/api/v3/mvccpb"
)

func ObjectPrefix() string {
	return etcdPrefix + "/object/"
}

func ObjectKey(kind string, id uint64) string {
	return ObjectPrefix() + kind + "/" + strconv.FormatUint(id, 10)
}

type ObjectRecord struct {
	CurrentObjectEpoch         uint64 `json:"current_object_epoch"`
	LatestActivatedObjectEpoch uint64 `json:"latest_activated_object_epoch"`
}

func EncodeObjectRecord(object ObjectRecord) (string, error) {
	value, err := json.Marshal(object)
	if err != nil {
		return "", err
	}
	return string(value), nil
}

func DecodeObjectRecord(kv *mvccpb.KeyValue) (ObjectRecord, error) {
	var object ObjectRecord
	if err := json.Unmarshal(kv.Value, &object); err != nil {
		return ObjectRecord{}, err
	}
	if kv.Lease != 0 {
		return ObjectRecord{}, errors.New("object record has a lease")
	}
	if object.CurrentObjectEpoch >= uint64(math.MaxInt64) || object.LatestActivatedObjectEpoch >= uint64(math.MaxInt64) {
		return ObjectRecord{}, errors.New("object epoch exhausted")
	}
	if object.LatestActivatedObjectEpoch > object.CurrentObjectEpoch {
		return ObjectRecord{}, errors.New("latest activated object epoch is newer than current object epoch")
	}
	return object, nil
}

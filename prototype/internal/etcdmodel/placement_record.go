package etcdmodel

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"

	"go.etcd.io/etcd/api/v3/mvccpb"
)

func PlacementPrefix() string {
	return etcdPrefix + "/placement/"
}

func PlacementKey(kind string, id uint64) string {
	return PlacementPrefix() + kind + "/" + strconv.FormatUint(id, 10)
}

func ParsePlacementKey(key string) (string, uint64, error) {
	remainder := strings.TrimPrefix(key, PlacementPrefix())
	parts := strings.Split(remainder, "/")
	if remainder == key || len(parts) != 2 || parts[0] == "" {
		return "", 0, errors.New("invalid placement key")
	}
	id, err := strconv.ParseUint(parts[1], 10, 64)
	if err != nil {
		return "", 0, errors.New("invalid placement key")
	}
	return parts[0], id, nil
}

// PlacementRecord identifies the runtime selected for an object.
// The placement and runtime registration share one lease, so the placement
// cannot outlive the runtime incarnation it describes.
type PlacementRecord struct {
	RuntimeID   string `json:"runtime_id"`
	ClusterID   string `json:"cluster_id"`
	ObjectEpoch uint64 `json:"object_epoch"`
	Draining    bool   `json:"draining,omitempty"`
}

func EncodePlacementRecord(placement PlacementRecord) (string, error) {
	value, err := json.Marshal(placement)
	if err != nil {
		return "", err
	}
	return string(value), nil
}

func DecodePlacementRecord(kv *mvccpb.KeyValue) (PlacementRecord, error) {
	if kv.Lease == 0 {
		return PlacementRecord{}, errors.New("placement has no runtime lease")
	}
	var placement PlacementRecord
	if err := json.Unmarshal(kv.Value, &placement); err != nil {
		return PlacementRecord{}, err
	}
	if placement.RuntimeID == "" || placement.ClusterID == "" || placement.ObjectEpoch == 0 {
		return PlacementRecord{}, errors.New("placement record has missing fields")
	}
	return placement, nil
}

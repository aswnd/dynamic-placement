package etcdmodel

import (
	"encoding/json"
	"errors"

	"prototype/internal/validation"
)

func RuntimePrefix() string {
	return etcdPrefix + "/runtime/"
}

func RuntimeClusterPrefix(clusterID string) string {
	return RuntimePrefix() + clusterID + "/"
}

func RuntimeKey(clusterID, runtimeID string) string {
	return RuntimeClusterPrefix(clusterID) + runtimeID
}

// RuntimeAddress and ClusterID are immutable for the lifetime of a runtime
// lease. PlacementDisabled may become true to retire the incarnation from new
// placement decisions while its existing placements remain valid.
type RuntimeRecord struct {
	RuntimeAddress    string `json:"runtime_address"`
	ClusterID         string `json:"cluster_id"`
	PlacementDisabled bool   `json:"placement_disabled,omitempty"`
}

func EncodeRuntimeRecord(record RuntimeRecord) (string, error) {
	value, err := json.Marshal(record)
	if err != nil {
		return "", err
	}
	return string(value), nil
}

func DecodeRuntimeRecord(value []byte) (RuntimeRecord, error) {
	var record RuntimeRecord
	if err := json.Unmarshal(value, &record); err != nil {
		return RuntimeRecord{}, err
	}
	if record.ClusterID == "" || record.RuntimeAddress == "" {
		return RuntimeRecord{}, errors.New("runtime record has missing fields")
	}
	runtimeAddress, err := validation.ValidateGRPCAddress(record.RuntimeAddress)
	if err != nil {
		return RuntimeRecord{}, err
	}
	record.RuntimeAddress = runtimeAddress
	return record, nil
}

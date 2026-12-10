package placementpolicy

import (
	"math/rand/v2"

	"prototype/internal/etcdmodel"

	"go.etcd.io/etcd/api/v3/mvccpb"
)

// SelectRelocationRuntime chooses a live runtime in targetClusterID, excluding
// the source runtime. Relocation goals are exact rather than proximity hints.
func SelectRelocationRuntime(
	targetClusterID string,
	sourceRuntimeKey string,
	runtimes []*mvccpb.KeyValue,
) (*mvccpb.KeyValue, error) {
	var candidates []*mvccpb.KeyValue
	for _, runtime := range runtimes {
		if runtime.Lease == 0 || string(runtime.Key) == sourceRuntimeKey {
			continue
		}
		record, err := etcdmodel.DecodeRuntimeRecord(runtime.Value)
		if err != nil || record.PlacementDisabled || record.ClusterID != targetClusterID {
			continue
		}
		candidates = append(candidates, runtime)
	}
	if len(candidates) == 0 {
		return nil, ErrNoEligibleRuntimes
	}
	return candidates[rand.IntN(len(candidates))], nil
}

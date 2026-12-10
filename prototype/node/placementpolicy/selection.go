package placementpolicy

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"

	"prototype/internal/etcdmodel"

	"go.etcd.io/etcd/api/v3/mvccpb"
)

var ErrNoEligibleRuntimes = errors.New("no eligible runtimes registered")

func selectRuntimeClosestTo(
	preferredClusterID string,
	preferredRuntimeKey string,
	excludedRuntimeKey string,
	runtimes []*mvccpb.KeyValue,
) (*mvccpb.KeyValue, error) {
	if _, ok := clusterDistances[preferredClusterID]; !ok {
		return nil, fmt.Errorf("no distances configured for cluster %q", preferredClusterID)
	}

	closestDistance := math.MaxFloat64
	validRuntimeFound := false
	var candidates []*mvccpb.KeyValue
	for _, runtime := range runtimes {
		if runtime.Lease == 0 {
			return nil, errors.New("runtime has no lease")
		}
		record, err := etcdmodel.DecodeRuntimeRecord(runtime.Value)
		if err != nil {
			continue
		}
		distance, ok := ClusterDistance(preferredClusterID, record.ClusterID)
		if !ok {
			continue
		}
		validRuntimeFound = true
		if record.PlacementDisabled || string(runtime.Key) == excludedRuntimeKey {
			continue
		}

		switch {
		case distance < closestDistance:
			closestDistance = distance
			candidates = []*mvccpb.KeyValue{runtime}
		case distance == closestDistance:
			candidates = append(candidates, runtime)
		}
	}

	if len(candidates) == 0 {
		if validRuntimeFound {
			return nil, ErrNoEligibleRuntimes
		}
		return nil, errors.New("no valid runtimes registered")
	}
	for _, candidate := range candidates {
		if string(candidate.Key) == preferredRuntimeKey {
			return candidate, nil
		}
	}
	return candidates[rand.IntN(len(candidates))], nil
}

package placementpolicy

import "go.etcd.io/etcd/api/v3/mvccpb"

// SelectCreationRuntime chooses a runtime in placementHintClusterID when a
// hint is provided, or in originClusterID otherwise. Within the closest
// cluster, it prefers the runtime making the decision.
func SelectCreationRuntime(
	placementHintClusterID string,
	originClusterID string,
	originRuntimeKey string,
	runtimes []*mvccpb.KeyValue,
) (*mvccpb.KeyValue, error) {
	preferredClusterID := placementHintClusterID
	if preferredClusterID == "" {
		preferredClusterID = originClusterID
	}
	return selectRuntimeClosestTo(preferredClusterID, originRuntimeKey, "", runtimes)
}

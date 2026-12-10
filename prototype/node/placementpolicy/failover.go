package placementpolicy

import "go.etcd.io/etcd/api/v3/mvccpb"

// SelectFailoverRuntime chooses a runtime in previousClusterID to keep state
// local, or one in the closest cluster. Within that cluster, it prefers the
// runtime making the decision.
func SelectFailoverRuntime(
	previousClusterID string,
	originRuntimeKey string,
	runtimes []*mvccpb.KeyValue,
) (*mvccpb.KeyValue, error) {
	return selectRuntimeClosestTo(previousClusterID, originRuntimeKey, "", runtimes)
}

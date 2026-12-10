package node

import (
	"sync/atomic"
	"time"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/grpcidentity"
	objectsdk "prototype/internal/object_sdk"
	"prototype/node/incarnation"
	"prototype/node/incarnation/activation"
	"prototype/node/incarnation/relocationpolicy"
	"prototype/node/placement"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const placementLookupTimeout = 10 * time.Second

var _ nodev1.NodeServiceServer = (*Node)(nil)

// Node serves public and internal invocations and owns one local runtime.
type Node struct {
	nodev1.UnimplementedNodeServiceServer
	runtimeID               string
	runtimeAddress          string
	clusterID               string
	etcd                    *clientv3.Client
	incarnationDependencies incarnation.Dependencies
	objectFactories         map[string]objectsdk.Factory
	active                  atomic.Pointer[incarnation.Incarnation]
	placementCache          *placement.Cache
	connections             *grpcidentity.ConnectionCache
}

// New creates a node service and runtime supervisor.
func New(
	etcd *clientv3.Client,
	runtimeID string,
	runtimeAddress string,
	clusterID string,
	relocationMode incarnation.RelocationMode,
	relocationPolicy relocationpolicy.Config,
	activationDependencies activation.Dependencies,
	objectFactories map[string]objectsdk.Factory,
) *Node {
	if activationDependencies.Checkpoints == nil {
		activationDependencies.Checkpoints = newCheckpointStore()
	}
	if activationDependencies.Baselines == nil {
		activationDependencies.Baselines = activation.NewBaselineLoader()
	}
	connections := grpcidentity.NewConnectionCache(
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	node := &Node{
		runtimeID:      runtimeID,
		runtimeAddress: runtimeAddress,
		clusterID:      clusterID,
		etcd:           etcd,
		incarnationDependencies: incarnation.Dependencies{
			Activations:      activationDependencies,
			Connections:      connections,
			RelocationMode:   relocationMode,
			RelocationPolicy: relocationPolicy,
			RelocationPolicyStore: relocationpolicy.NewStore(
				activationDependencies.ObjectStore,
				activationDependencies.ObjectStoreBucket,
			),
		},
		objectFactories: objectFactories,
		placementCache:  placement.NewCache(etcd, clusterID, runtimeID, placementLookupTimeout),
		connections:     connections,
	}
	return node
}

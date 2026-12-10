package incarnation

import (
	"context"
	"strconv"
	"sync"
	"time"

	"prototype/internal/activationtypes"
	"prototype/internal/grpcidentity"
	objectsdk "prototype/internal/object_sdk"
	"prototype/node/incarnation/activation"
	"prototype/node/incarnation/relocationpolicy"

	clientv3 "go.etcd.io/etcd/client/v3"
)

type Incarnation struct {
	runtimeID      string
	runtimeAddress string
	clusterID      string

	leaseMu         sync.Mutex
	leaseID         int64
	leaseValidUntil time.Time
	fenceCtx        context.Context
	cancelFence     context.CancelFunc
	fenceOnce       sync.Once

	activationsMu        sync.Mutex
	activations          map[activationtypes.Key]*objectState
	objectFactories      map[string]objectsdk.Factory
	acceptingActivations bool
	activationGeneration uint64
	relocationMode       RelocationMode
	relocationPolicy     *relocationpolicy.Manager
	relocationPolicyOnce sync.Once
	precopyMu            sync.Mutex
	precopySessions      map[string]*activation.PassiveRelocationSession

	etcd                   *clientv3.Client
	activationDependencies activation.Dependencies
	connections            *grpcidentity.ConnectionCache
}

type Dependencies struct {
	Activations           activation.Dependencies
	Connections           *grpcidentity.ConnectionCache
	RelocationMode        RelocationMode
	RelocationPolicy      relocationpolicy.Config
	RelocationPolicyStore *relocationpolicy.Store
}

func New(
	runtimeID string,
	runtimeAddress string,
	clusterID string,
	etcd *clientv3.Client,
	dependencies Dependencies,
	objectFactories map[string]objectsdk.Factory,
) *Incarnation {
	fenceCtx, cancelFence := context.WithCancel(context.Background())
	relocationMode := dependencies.RelocationMode
	if relocationMode == "" {
		relocationMode = RelocationModePrecopy
	}
	policyConfig := dependencies.RelocationPolicy
	policy := relocationpolicy.NewConfigured(clusterID, dependencies.RelocationPolicyStore, policyConfig)

	incarnation := &Incarnation{
		runtimeID:              runtimeID,
		runtimeAddress:         runtimeAddress,
		clusterID:              clusterID,
		fenceCtx:               fenceCtx,
		cancelFence:            cancelFence,
		activations:            make(map[activationtypes.Key]*objectState),
		objectFactories:        objectFactories,
		acceptingActivations:   true,
		relocationMode:         relocationMode,
		relocationPolicy:       policy,
		precopySessions:        make(map[string]*activation.PassiveRelocationSession),
		etcd:                   etcd,
		activationDependencies: dependencies.Activations,
		connections:            dependencies.Connections,
	}
	return incarnation
}

func (r *Incarnation) incarnationID() string {
	return r.runtimeID + ":" + strconv.FormatInt(r.leaseIDValue(), 10)
}

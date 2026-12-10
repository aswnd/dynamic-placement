package node

import (
	"context"
	"log"
	"time"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/retry"
	"prototype/node/incarnation"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	drainTimeout             = 10 * time.Second
	incarnationRetryInterval = time.Second
)

func (n *Node) invokeThisIncarnation(ctx context.Context, request *nodev1.InternalInvokeRequest) (*nodev1.InternalInvokeResponse, error) {
	active := n.active.Load()
	if active == nil {
		return nil, status.Error(codes.Aborted, "runtime has no active incarnation")
	}
	return active.Invoke(ctx, request)
}

// Run creates and supervises lease incarnations until the node is stopped. A
// lost incarnation is fenced and fully stopped before its
// replacement is acquired and published.
func (n *Node) Run(ctx context.Context) {
	defer n.placementCache.Close()
	defer n.connections.Close()
	for ctx.Err() == nil {
		current := incarnation.New(
			n.runtimeID,
			n.runtimeAddress,
			n.clusterID,
			n.etcd,
			n.incarnationDependencies,
			n.objectFactories,
		)
		if err := current.Acquire(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("acquire runtime incarnation: %v", err)
			if err := retry.Wait(ctx, incarnationRetryInterval); err != nil {
				return
			}
			continue
		}

		n.active.Store(current)
		current.StartRelocationPolicy()
		go current.RenewLease()

		select {
		case <-ctx.Done():
			n.active.CompareAndSwap(current, nil)
			n.stopGracefully(current)
			current.LogStopped("graceful_shutdown")
			return
		case <-current.Fenced():
			n.active.CompareAndSwap(current, nil)
			n.stopFenced(current)
			current.LogStopped("fenced")
		}
	}
}

func (n *Node) stopGracefully(current *incarnation.Incarnation) {
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), drainTimeout)
	defer cancelDrain()
	if err := current.DisablePlacements(drainCtx); err != nil {
		log.Printf("disable runtime placements before draining: %v", err)
		current.FenceWithReason("shutdown_disable_placements_failed")
		_ = current.WaitForActivations(context.Background())
		if err := current.Revoke(context.Background()); err != nil {
			log.Printf("revoke runtime incarnation lease: %v", err)
		}
		return
	}

	current.StopCreatingActivations()
	current.ShutdownActivationsGracefully()

	if err := current.WaitForActivations(drainCtx); err != nil {
		current.FenceWithReason("shutdown_drain_timeout")
		_ = current.WaitForActivations(context.Background())
	}
	if err := current.Revoke(context.Background()); err != nil {
		log.Printf("revoke runtime incarnation lease: %v", err)
	}
}

func (n *Node) stopFenced(current *incarnation.Incarnation) {
	current.StopCreatingActivations()
	current.FenceWithReason("supervisor_observed_fence")
	_ = current.WaitForActivations(context.Background())
	if err := current.Revoke(context.Background()); err != nil {
		log.Printf("revoke fenced runtime incarnation lease: %v", err)
	}
}

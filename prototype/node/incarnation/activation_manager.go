package incarnation

import (
	"context"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/activationtypes"
	"prototype/node/incarnation/activation"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type objectState struct {
	placement   *nodev1.Placement
	activation  *activation.Activation
	prepared    *activation.PreparedRelocation
	fenceBefore uint64
	relocating  bool
	draining    bool
}

func (r *Incarnation) StopCreatingActivations() {
	r.activationsMu.Lock()
	defer r.activationsMu.Unlock()
	r.acceptingActivations = false
}

func (r *Incarnation) ShutdownActivationsGracefully() {
	r.activationsMu.Lock()
	activations := make([]*activation.Activation, 0, len(r.activations))
	for _, state := range r.activations {
		if state.activation != nil {
			activations = append(activations, state.activation)
		}
	}
	r.activationsMu.Unlock()
	for _, activation := range activations {
		activation.ShutdownGracefully()
	}
}

func (r *Incarnation) WaitForActivations(ctx context.Context) error {
	r.activationsMu.Lock()
	activations := make([]*activation.Activation, 0, len(r.activations))
	for _, state := range r.activations {
		if state.activation != nil {
			activations = append(activations, state.activation)
		}
	}
	r.activationsMu.Unlock()
	for _, activation := range activations {
		select {
		case <-activation.Done():
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (r *Incarnation) getOrCreateActivation(
	requestCtx context.Context,
	placement *nodev1.Placement,
) (*activation.Activation, error) {
	r.activationsMu.Lock()
	defer r.activationsMu.Unlock()

	if !r.acceptingActivations {
		return nil, status.Error(codes.Aborted, "runtime is shutting down before request admission")
	}

	key := activationtypes.Key{Kind: placement.GetObjectKind(), ID: placement.GetObjectId()}
	state := r.activations[key]
	if state != nil {
		if state.draining {
			return nil, status.Error(codes.Aborted, "object placement is draining")
		}
		if placement.GetObjectEpoch() < state.fenceBefore {
			return nil, status.Error(codes.Aborted, "object epoch is fenced")
		}
		if state.placement != nil {
			if !placementsMatchOwnership(state.placement, placement) {
				return nil, status.Error(codes.Aborted, "placement does not match the runtime's admitted ownership")
			}
			if state.activation != nil {
				return state.activation, nil
			}
		}
	}

	factory, found := r.objectFactories[key.Kind]
	if !found {
		return nil, status.Errorf(codes.NotFound, "object kind %q is not registered", key.Kind)
	}
	if state == nil {
		state = &objectState{}
		r.activations[key] = state
	}
	if state.placement == nil {
		state.placement = placement
		state.fenceBefore = max(state.fenceBefore, placement.GetObjectEpoch())
	}

	r.activationGeneration++
	object := activation.New(activation.Config{
		Key:                key,
		Factory:            factory,
		Generation:         r.activationGeneration,
		Placement:          state.placement,
		Prepared:           state.prepared,
		PassiveRelocations: r.precopySessionsForPlacement(state.placement),
		FenceContext:       r.fenceCtx,
		CheckFenced:        r.checkFenced,
		Fence:              r.disablePlacementsAndFence,
		Remove:             r.removeActivation,
		Dependencies:       r.activationDependencies,
	})
	state.prepared = nil
	state.activation = object
	go object.Run()
	return object, nil
}

func placementsMatchOwnership(left, right *nodev1.Placement) bool {
	return left.GetRuntimeId() == right.GetRuntimeId() &&
		left.GetObjectEpoch() == right.GetObjectEpoch() &&
		left.GetLeaseId() == right.GetLeaseId() &&
		left.GetClusterId() == right.GetClusterId() &&
		left.GetRuntimeAddress() == right.GetRuntimeAddress() &&
		left.GetRecoverySourceObjectEpoch() == right.GetRecoverySourceObjectEpoch() &&
		left.GetRecoverySourceClusterId() == right.GetRecoverySourceClusterId() &&
		left.GetObjectKind() == right.GetObjectKind() &&
		left.GetObjectId() == right.GetObjectId()
}

func (r *Incarnation) removeActivation(key activationtypes.Key, generation uint64) {
	r.activationsMu.Lock()
	defer r.activationsMu.Unlock()
	state := r.activations[key]
	if state != nil && state.activation != nil && state.activation.Generation() == generation {
		state.activation = nil
	}
}

package incarnation

import (
	"context"
	"io"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/activationtypes"
	"prototype/internal/eventlog"
	"prototype/node/incarnation/activation"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func (r *Incarnation) HandlePrecopy(stream nodev1.NodeService_InternalPrecopyServer) error {
	request, err := stream.Recv()
	if err != nil {
		return err
	}
	var identity *nodev1.PrecopyIdentity
	starting := false
	if start := request.GetStart(); start != nil {
		identity = start.GetIdentity()
		starting = true
	} else if resume := request.GetResume(); resume != nil {
		identity = resume.GetIdentity()
	} else {
		return status.Error(codes.InvalidArgument, "pre-copy stream must start or resume a session")
	}
	if err := r.validatePrecopyTarget(identity); err != nil {
		return err
	}

	session, err := r.precopySession(identity, starting)
	if err != nil {
		return err
	}
	generation, err := session.Attach(identity)
	if err != nil {
		return err
	}
	reconnectable := false
	defer func() {
		if reconnectable {
			session.Detach(generation)
			return
		}
		session.Close()
	}()

	if starting {
		applied, err := session.PrepareBaseline(generation)
		if err != nil {
			return err
		}
		if err := stream.Send(&nodev1.PrecopyResponse{Response: &nodev1.PrecopyResponse_BaselineReady{
			BaselineReady: &nodev1.PrecopyBaselineReady{AppliedThrough: applied},
		}}); err != nil {
			reconnectable = true
			return err
		}
	} else {
		applied, err := session.AppliedThrough(generation)
		if err != nil {
			return err
		}
		if err := stream.Send(&nodev1.PrecopyResponse{Response: &nodev1.PrecopyResponse_ResumeFrom{
			ResumeFrom: &nodev1.PrecopyResumeFrom{AppliedThrough: applied},
		}}); err != nil {
			reconnectable = true
			return err
		}
	}

	for {
		request, err := stream.Recv()
		if err != nil {
			reconnectable = true
			if err == io.EOF {
				return nil
			}
			return err
		}
		switch {
		case request.GetFrame() != nil:
			applied, err := session.ApplyFrame(generation, request.GetFrame())
			if err != nil {
				return err
			}
			if err := stream.Send(&nodev1.PrecopyResponse{Response: &nodev1.PrecopyResponse_AppliedThrough{
				AppliedThrough: &nodev1.PrecopyAppliedThrough{Sequence: applied},
			}}); err != nil {
				reconnectable = true
				return err
			}
		case request.GetCatchupBarrier() != nil:
			applied, err := session.Catchup(generation, request.GetCatchupBarrier().GetThroughSequence())
			if err != nil {
				return err
			}
			if err := stream.Send(&nodev1.PrecopyResponse{Response: &nodev1.PrecopyResponse_CatchupDone{
				CatchupDone: &nodev1.PrecopyCatchupDone{AppliedThrough: applied},
			}}); err != nil {
				reconnectable = true
				return err
			}
		case request.GetHandover() != nil:
			handoverStage := startPrecopyTargetStage(identity, "accept_handover")
			prepared, err := session.CompleteHandover(generation, request.GetHandover())
			if err != nil {
				handoverStage.End(err)
				// Ordinary startup can recover the committed suffix from Garage
				// using this passive prefix. Keep it until the session expires.
				reconnectable = true
				return err
			}
			if err := r.acceptPreparedHandover(stream.Context(), request.GetHandover().GetPlacement(), prepared); err != nil {
				handoverStage.End(err)
				return err
			}
			handoverStage.End(nil, "final_sequence", request.GetHandover().GetProof().GetFinalSequence())
			session.Close()
			if err := stream.Send(&nodev1.PrecopyResponse{Response: &nodev1.PrecopyResponse_HandoverAccepted{
				HandoverAccepted: &nodev1.PrecopyHandoverAccepted{},
			}}); err != nil {
				return err
			}
			return nil
		case request.GetCancel() != nil:
			session.Close()
			return nil
		default:
			return status.Error(codes.InvalidArgument, "pre-copy stream request is invalid")
		}
	}
}

func startPrecopyTargetStage(identity *nodev1.PrecopyIdentity, stage string) *eventlog.TimedEvent {
	return eventlog.StartTimed("precopy_target_stage",
		"mode", "precopy",
		"session_id", identity.GetSessionId(),
		"object_kind", identity.GetObjectKind(),
		"object_id", identity.GetObjectId(),
		"source_runtime_id", identity.GetSourceRuntimeId(),
		"source_cluster_id", identity.GetSourceClusterId(),
		"source_epoch", identity.GetSourceObjectEpoch(),
		"target_runtime_id", identity.GetTargetRuntimeId(),
		"target_cluster_id", identity.GetTargetClusterId(),
		"target_epoch", identity.GetTargetObjectEpoch(),
		"stage", stage,
	)
}

func (r *Incarnation) validatePrecopyTarget(identity *nodev1.PrecopyIdentity) error {
	if identity == nil || identity.GetTargetRuntimeId() != r.runtimeID ||
		identity.GetTargetClusterId() != r.clusterID {
		return status.Error(codes.Aborted, "pre-copy session targets another runtime")
	}
	leaseMatches, fenced := r.checkLease(identity.GetTargetLeaseId())
	if fenced {
		return status.Error(codes.FailedPrecondition, "runtime is fenced")
	}
	if !leaseMatches {
		return status.Error(codes.Aborted, "pre-copy target lease changed")
	}
	return nil
}

func (r *Incarnation) precopySession(
	identity *nodev1.PrecopyIdentity,
	starting bool,
) (*activation.PassiveRelocationSession, error) {
	r.precopyMu.Lock()
	defer r.precopyMu.Unlock()
	existing := r.precopySessions[identity.GetSessionId()]
	if existing != nil {
		if !proto.Equal(existing.Identity(), identity) {
			return nil, status.Error(codes.FailedPrecondition, "pre-copy session identity changed")
		}
		return existing, nil
	}
	if !starting {
		return nil, status.Error(codes.NotFound, "pre-copy session is unknown")
	}
	session, err := activation.NewPassiveRelocationSession(r.fenceCtx, identity, r.activationDependencies)
	if err != nil {
		return nil, err
	}
	r.precopySessions[identity.GetSessionId()] = session
	go func(sessionID string, expected *activation.PassiveRelocationSession) {
		<-expected.Done()
		r.precopyMu.Lock()
		if r.precopySessions[sessionID] == expected {
			delete(r.precopySessions, sessionID)
		}
		r.precopyMu.Unlock()
	}(identity.GetSessionId(), session)
	return session, nil
}

func (r *Incarnation) precopySessionsForPlacement(
	placement *nodev1.Placement,
) []*activation.PassiveRelocationSession {
	r.precopyMu.Lock()
	defer r.precopyMu.Unlock()
	var matches []*activation.PassiveRelocationSession
	for _, session := range r.precopySessions {
		if session.MatchesPlacement(placement) {
			matches = append(matches, session)
		}
	}
	return matches
}

func (r *Incarnation) acceptPreparedHandover(
	_ context.Context,
	placement *nodev1.Placement,
	prepared *activation.PreparedRelocation,
) error {
	if err := r.validatePlacement(placement); err != nil {
		return err
	}
	key := activationtypes.Key{Kind: placement.GetObjectKind(), ID: placement.GetObjectId()}
	r.activationsMu.Lock()
	state := r.activations[key]
	if state == nil {
		state = &objectState{}
		r.activations[key] = state
	}
	if state.draining || placement.GetObjectEpoch() < state.fenceBefore {
		r.activationsMu.Unlock()
		return status.Error(codes.Aborted, "prepared successor epoch is fenced")
	}
	if state.placement != nil && !placementsMatchOwnership(state.placement, placement) {
		r.activationsMu.Unlock()
		return status.Error(codes.Aborted, "prepared handover conflicts with admitted ownership")
	}
	existing := state.activation
	if existing == nil {
		state.placement = proto.Clone(placement).(*nodev1.Placement)
		state.prepared = prepared
	}
	r.activationsMu.Unlock()
	if existing != nil {
		existing.OfferPreparedRelocation(prepared)
	}

	_, err := r.getOrCreateActivation(r.fenceCtx, placement)
	return err
}

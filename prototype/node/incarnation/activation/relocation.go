package activation

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"sync"
	"time"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/eventlog"
	"prototype/internal/failpoint"
	"prototype/internal/grpcidentity"
	"prototype/internal/object_sdk/storage"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	precopyEventBuffer      = 4096
	precopyReplayLimit      = 64 << 20
	precopyReconnectInitial = 100 * time.Millisecond
	precopyReconnectMaximum = 2 * time.Second
	precopyAttachTimeout    = 20 * time.Second
	precopyPrepareTimeout   = 60 * time.Second
	precopyHandoverTimeout  = 10 * time.Second
)

type RelocationConfig struct {
	Target       *nodev1.Placement
	Operation    *eventlog.Operation
	MarkDraining func(context.Context) error
	Commit       func(context.Context, uint64, *nodev1.Placement) (*nodev1.Placement, error)
	Committed    func(context.Context, *nodev1.Placement, *eventlog.Stage, uint64)
}

// Relocate runs one activation-owned relocation session from pre-copy through
// handover. All session-local transport and replay state is discarded when this
// method returns.
func (o *Activation) Relocate(ctx context.Context, config RelocationConfig) (err error) {
	if config.Target == nil || config.Operation == nil || config.MarkDraining == nil ||
		config.Commit == nil || config.Committed == nil {
		return status.Error(codes.InvalidArgument, "relocation configuration is incomplete")
	}

	stage := config.Operation.StartStage("precopy_session")
	session, err := newRelocationSession(o, config.Target)
	stage.End(err)
	if err != nil {
		return err
	}
	config.Operation.With("session_id", session.identity.GetSessionId())
	o.relocationMu.Lock()
	if o.relocation != nil {
		o.relocationMu.Unlock()
		session.Close()
		return status.Error(codes.Aborted, "activation relocation is already in progress")
	}
	o.relocation = session
	o.relocationOperationID = config.Operation.ID()
	o.relocationMu.Unlock()
	attached := false
	defer func() {
		if attached {
			o.detachRelocation(session)
		}
		session.Close()
		o.relocationMu.Lock()
		if o.relocation == session {
			o.relocation = nil
			o.relocationOperationID = ""
		}
		o.relocationMu.Unlock()
	}()

	attachCtx, cancelAttach := context.WithTimeout(ctx, precopyAttachTimeout)
	stage = config.Operation.StartStage("precopy_attach")
	garageThrough, err := o.attachRelocation(attachCtx, session, config.Operation)
	cancelAttach()
	stage.End(err, "garage_through", garageThrough)
	if err != nil {
		return err
	}
	attached = true
	prepareCtx, cancelPrepare := context.WithTimeout(ctx, precopyPrepareTimeout)
	defer cancelPrepare()
	stage = config.Operation.StartStage("precopy_catchup")
	session.Start(garageThrough)
	catchup, err := o.startRelocationCatchup(prepareCtx)
	if err != nil {
		stage.End(err)
		return err
	}
	select {
	case err = <-catchup:
		if err != nil {
			stage.End(err)
			return err
		}
	case <-prepareCtx.Done():
		err = status.FromContextError(prepareCtx.Err()).Err()
		stage.End(err)
		return err
	case <-o.fenceCtx.Done():
		err = status.Error(codes.FailedPrecondition, "runtime fenced during relocation preparation")
		stage.End(err)
		return err
	}
	stage.End(nil, "garage_through", garageThrough)
	cancelPrepare()
	if o.failpoints.Trigger(failpoint.PrecopyStopBeforeFinalFrame,
		"object_kind", o.key.Kind, "object_id", o.key.ID, "session_id", session.identity.GetSessionId()) {
		// The test supplies one more write while admission is still open.
		// Its uploaded frame becomes the sealed final frame at cutover.
		if _, err := session.StopBeforeFrames(ctx, 1); err != nil {
			return err
		}
	} else if o.failpoints.Trigger(failpoint.PrecopyStopBeforeTwoFrames,
		"object_kind", o.key.Kind, "object_id", o.key.ID, "session_id", session.identity.GetSessionId()) {
		// Keep admissions open until both withheld writes have uploaded.
		if _, err := session.StopBeforeFrames(ctx, 2); err != nil {
			return err
		}
	}

	downtime := config.Operation.StartStage("downtime")
	cutover := config.Operation.StartStage("cutover")
	downtimeEnded := false
	cutoverEnded := false
	defer func() {
		if !downtimeEnded {
			downtime.End(err)
		}
		if !cutoverEnded {
			cutover.End(err)
		}
	}()
	stage = config.Operation.StartStage("mark_draining")
	err = config.MarkDraining(ctx)
	stage.End(err)
	if err != nil {
		return err
	}
	o.hitFailpoint(failpoint.RelocationAfterMarkDraining,
		"target_cluster_id", config.Target.GetClusterId())
	o.ShutdownGracefully()
	stage = config.Operation.StartStage("drain")
	err = o.WaitForDrain(ctx, config.Operation)
	stage.End(err)
	if err != nil {
		return err
	}
	o.hitFailpoint(failpoint.RelocationAfterDrain,
		"target_cluster_id", config.Target.GetClusterId())
	stage = config.Operation.StartStage("seal")
	finalSequence, err := o.Seal(ctx)
	if err != nil {
		stage.End(err)
		return err
	}
	if o.garageThrough != finalSequence {
		err = status.Error(codes.DataLoss, "sealed source epoch is not fully uploaded to Garage")
		stage.End(err, "final_sequence", finalSequence, "garage_through", o.garageThrough)
		return err
	}
	stage.End(nil, "final_sequence", finalSequence, "garage_through", o.garageThrough)
	o.hitFailpoint(failpoint.RelocationAfterSeal,
		"target_cluster_id", config.Target.GetClusterId(), "final_sequence", finalSequence)
	stage = config.Operation.StartStage("commit")
	committed, err := config.Commit(ctx, finalSequence, config.Target)
	stage.End(err, "final_sequence", finalSequence)
	if err != nil {
		return err
	}
	o.hitFailpoint(failpoint.RelocationAfterCommit,
		"target_cluster_id", config.Target.GetClusterId(),
		"target_runtime_id", committed.GetRuntimeId(),
		"target_object_epoch", committed.GetObjectEpoch(),
		"final_sequence", finalSequence,
	)
	cutover.End(nil,
		"final_sequence", finalSequence,
		"committed_target_runtime_id", committed.GetRuntimeId(),
		"committed_target_cluster_id", committed.GetClusterId(),
		"committed_target_epoch", committed.GetObjectEpoch(),
	)
	cutoverEnded = true

	if placementsMatchRelocationTarget(committed, config.Target) {
		// Deliver the committed handover before source-local bookkeeping so the
		// target can begin activation immediately after the etcd cutover.
		stage = config.Operation.StartStage("handover")
		handoverCtx, cancel := context.WithTimeout(ctx, precopyHandoverTimeout)
		err := session.Handover(handoverCtx, committed, finalSequence, o.garageThrough)
		cancel()
		stage.End(err, "final_sequence", finalSequence)
		if err != nil {
			// The placement transaction has committed. Losing this optimization
			// cannot turn a successful relocation into a failed one.
			log.Printf("deliver completed relocation handover for %s/%d: %v", o.key.Kind, o.key.ID, err)
		}
	}
	config.Committed(ctx, committed, downtime, finalSequence)
	downtimeEnded = true
	return nil
}

func (o *Activation) currentRelocationOperationID() string {
	o.relocationMu.Lock()
	defer o.relocationMu.Unlock()
	return o.relocationOperationID
}

func placementsMatchRelocationTarget(committed, prepared *nodev1.Placement) bool {
	return committed.GetRuntimeId() == prepared.GetRuntimeId() &&
		committed.GetLeaseId() == prepared.GetLeaseId() &&
		committed.GetClusterId() == prepared.GetClusterId() &&
		committed.GetObjectEpoch() == prepared.GetObjectEpoch()
}

func (o *Activation) attachRelocation(
	ctx context.Context,
	session *RelocationSession,
	operation *eventlog.Operation,
) (uint64, error) {
	reply := make(chan uploadControlResult, 1)
	stage := operation.StartStage("precopy_attach_queue")
	select {
	case o.uploadControl <- uploadControl{attach: session, reply: reply}:
		stage.End(nil)
	case <-o.uploadWorkerDone:
		err := status.Error(codes.FailedPrecondition, "activation upload worker already stopped")
		stage.End(err)
		return 0, err
	case <-ctx.Done():
		err := status.FromContextError(ctx.Err()).Err()
		stage.End(err)
		return 0, err
	case <-o.fenceCtx.Done():
		err := status.Error(codes.FailedPrecondition, "runtime fenced before pre-copy attachment")
		stage.End(err)
		return 0, err
	}
	stage = operation.StartStage("precopy_attach_ack")
	select {
	case result := <-reply:
		stage.End(nil, "garage_through", result.garageThrough)
		return result.garageThrough, nil
	case <-ctx.Done():
		err := status.FromContextError(ctx.Err()).Err()
		stage.End(err)
		return 0, err
	case <-o.fenceCtx.Done():
		err := status.Error(codes.FailedPrecondition, "runtime fenced during pre-copy attachment")
		stage.End(err)
		return 0, err
	}
}

func (o *Activation) detachRelocation(session *RelocationSession) {
	o.uploadRelocationMu.Lock()
	if o.uploadRelocation == session {
		o.uploadRelocation = nil
	}
	o.uploadRelocationMu.Unlock()
}

func (o *Activation) startRelocationCatchup(ctx context.Context) (<-chan error, error) {
	o.relocationMu.Lock()
	session := o.relocation
	o.relocationMu.Unlock()
	if session == nil {
		return nil, status.Error(codes.Internal, "pre-copy stream is not attached")
	}
	return session.StartCatchup(o.persistedThrough.Load()), nil
}

type relocationEvent interface{ relocationEvent() }

type relocationFrameEvent struct{ frame *nodev1.PrecopyFrame }
type relocationCatchupEvent struct {
	through uint64
	reply   chan error
}
type relocationStopBeforeFrameEvent struct {
	count int
	reply chan uint64
}
type relocationHandoverEvent struct {
	request *nodev1.PrecopyHandover
	reply   chan error
}
type relocationCancelEvent struct{ reply chan struct{} }

func (relocationFrameEvent) relocationEvent()           {}
func (relocationCatchupEvent) relocationEvent()         {}
func (relocationStopBeforeFrameEvent) relocationEvent() {}
func (relocationHandoverEvent) relocationEvent()        {}
func (relocationCancelEvent) relocationEvent()          {}

type RelocationSession struct {
	activation *Activation
	target     *nodev1.Placement
	identity   *nodev1.PrecopyIdentity
	ctx        context.Context
	cancel     context.CancelFunc
	events     chan relocationEvent
	overflow   chan struct{}
	started    chan struct{}
	startOnce  sync.Once
	done       chan struct{}
}

func newRelocationSession(activation *Activation, target *nodev1.Placement) (*RelocationSession, error) {
	sessionBytes := make([]byte, 16)
	if _, err := rand.Read(sessionBytes); err != nil {
		return nil, status.Error(codes.Internal, "create relocation session ID")
	}
	ctx, cancel := context.WithCancel(activation.fenceCtx)
	return &RelocationSession{
		activation: activation,
		target:     proto.Clone(target).(*nodev1.Placement),
		identity: &nodev1.PrecopyIdentity{
			SessionId:         hex.EncodeToString(sessionBytes),
			ObjectKind:        activation.placement.GetObjectKind(),
			ObjectId:          activation.placement.GetObjectId(),
			SourceRuntimeId:   activation.placement.GetRuntimeId(),
			SourceLeaseId:     activation.placement.GetLeaseId(),
			SourceClusterId:   activation.placement.GetClusterId(),
			SourceObjectEpoch: activation.placement.GetObjectEpoch(),
			TargetRuntimeId:   target.GetRuntimeId(),
			TargetLeaseId:     target.GetLeaseId(),
			TargetClusterId:   target.GetClusterId(),
			TargetObjectEpoch: target.GetObjectEpoch(),
		},
		ctx:      ctx,
		cancel:   cancel,
		events:   make(chan relocationEvent, precopyEventBuffer),
		overflow: make(chan struct{}, 1),
		started:  make(chan struct{}),
		done:     make(chan struct{}),
	}, nil
}

func (s *RelocationSession) Start(garageThrough uint64) {
	s.identity.GarageThrough = garageThrough
	s.startOnce.Do(func() {
		close(s.started)
		go s.runStreamWorker()
	})
}

func (s *RelocationSession) Close() {
	select {
	case <-s.started:
		reply := make(chan struct{}, 1)
		select {
		case s.events <- relocationCancelEvent{reply: reply}:
			select {
			case <-reply:
			case <-time.After(100 * time.Millisecond):
			}
		default:
		}
	default:
	}
	s.cancel()
	select {
	case <-s.done:
	case <-time.After(time.Second):
	}
}

func (s *RelocationSession) Publish(batch storage.ChangeBatch) {
	frame, err := encodePrecopyFrame(batch)
	if err != nil {
		select {
		case s.overflow <- struct{}{}:
		default:
		}
		return
	}
	select {
	case s.events <- relocationFrameEvent{frame: frame}:
	default:
		select {
		case s.overflow <- struct{}{}:
		default:
		}
	}
}

func (s *RelocationSession) StartCatchup(through uint64) <-chan error {
	reply := make(chan error, 1)
	through = max(through, s.identity.GetGarageThrough())
	select {
	case s.events <- relocationCatchupEvent{through: through, reply: reply}:
	case <-s.ctx.Done():
		reply <- status.Error(codes.Canceled, "pre-copy session stopped")
	default:
		reply <- status.Error(codes.ResourceExhausted, "pre-copy event buffer is full")
	}
	return reply
}

// StopBeforeFrames is a test-only boundary: wait for count new uploaded frames
// to be withheld from the passive target after catch-up.
func (s *RelocationSession) StopBeforeFrames(ctx context.Context, count int) (uint64, error) {
	reply := make(chan uint64, 1)
	select {
	case s.events <- relocationStopBeforeFrameEvent{count: count, reply: reply}:
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-s.ctx.Done():
		return 0, status.Error(codes.Unavailable, "pre-copy session stopped before final frame")
	}
	select {
	case sequence := <-reply:
		return sequence, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-s.ctx.Done():
		return 0, status.Error(codes.Unavailable, "pre-copy session stopped before final frame")
	}
}

func (s *RelocationSession) Handover(
	ctx context.Context,
	placement *nodev1.Placement,
	finalSequence, garageThrough uint64,
) error {
	reply := make(chan error, 1)
	request := &nodev1.PrecopyHandover{
		Placement: proto.Clone(placement).(*nodev1.Placement),
		Proof: &nodev1.CompletedHandover{
			SessionId:         s.identity.GetSessionId(),
			SourceRuntimeId:   s.identity.GetSourceRuntimeId(),
			SourceLeaseId:     s.identity.GetSourceLeaseId(),
			SourceObjectEpoch: s.identity.GetSourceObjectEpoch(),
			TargetRuntimeId:   s.identity.GetTargetRuntimeId(),
			TargetLeaseId:     s.identity.GetTargetLeaseId(),
			TargetObjectEpoch: s.identity.GetTargetObjectEpoch(),
			FinalSequence:     finalSequence,
			GarageThrough:     garageThrough,
		},
	}
	select {
	case s.events <- relocationHandoverEvent{request: request, reply: reply}:
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case <-s.ctx.Done():
		return status.Error(codes.Canceled, "pre-copy session stopped before handover")
	}
	select {
	case err := <-reply:
		return err
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case <-s.ctx.Done():
		return status.Error(codes.Canceled, "pre-copy session stopped during handover")
	}
}

type sourceStreamState struct {
	replay          []*nodev1.PrecopyFrame
	replayBytes     int
	highest         uint64
	applied         uint64
	started         bool
	caughtUp        bool
	degraded        bool
	stopBeforeFrame chan uint64
	stopRemaining   int
	catchupThrough  uint64
	catchupReply    chan error
	catchupSent     bool
	handover        *nodev1.PrecopyHandover
	handoverReply   chan error
}

func (s *RelocationSession) runStreamWorker() {
	defer s.cancel()
	defer close(s.done)
	state := sourceStreamState{
		highest: s.identity.GetGarageThrough(),
		applied: s.identity.GetGarageThrough(),
	}
	backoff := time.Duration(0)
	for s.ctx.Err() == nil {
		if backoff > 0 {
			if !s.waitDisconnected(&state, backoff) {
				return
			}
		}
		stream, closeStream, err := s.openStream(&state)
		if err != nil {
			if !retryablePrecopyError(err) {
				s.failPendingEvents(&state, err)
				return
			}
			backoff = nextPrecopyBackoff(backoff)
			continue
		}
		backoff = precopyReconnectInitial
		err = s.serveStream(stream, &state)
		closeStream()
		state.catchupSent = false
		if err == nil || errors.Is(err, errRelocationSessionClosed) || s.ctx.Err() != nil {
			return
		}
		if !retryablePrecopyError(err) {
			s.failPendingEvents(&state, err)
			return
		}
		backoff = nextPrecopyBackoff(backoff)
	}
}

func (s *RelocationSession) openStream(
	state *sourceStreamState,
) (nodev1.NodeService_InternalPrecopyClient, func(), error) {
	connection, err := grpcidentity.NewConnection(
		s.target.GetRuntimeAddress(),
		grpcidentity.Node(s.target.GetRuntimeId()),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, func() {}, err
	}
	streamCtx, cancelStream := context.WithCancel(s.ctx)
	closeStream := func() {
		cancelStream()
		_ = connection.Close()
	}
	stream, err := nodev1.NewNodeServiceClient(connection).InternalPrecopy(streamCtx)
	if err != nil {
		closeStream()
		return nil, func() {}, err
	}
	request := &nodev1.PrecopyRequest{}
	if state.started {
		request.Request = &nodev1.PrecopyRequest_Resume{Resume: &nodev1.PrecopyResume{Identity: s.identity}}
	} else {
		request.Request = &nodev1.PrecopyRequest_Start{Start: &nodev1.PrecopyStart{Identity: s.identity}}
	}
	if err := stream.Send(request); err != nil {
		closeStream()
		return nil, func() {}, err
	}
	response, err := stream.Recv()
	if err != nil {
		closeStream()
		return nil, func() {}, err
	}
	if ready := response.GetBaselineReady(); ready != nil && !state.started {
		state.started = true
		state.applied = ready.GetAppliedThrough()
	} else if resume := response.GetResumeFrom(); resume != nil && state.started {
		state.applied = resume.GetAppliedThrough()
	} else {
		closeStream()
		return nil, func() {}, status.Error(codes.DataLoss, "pre-copy target returned an invalid handshake")
	}
	if state.applied > state.highest {
		closeStream()
		return nil, func() {}, status.Error(codes.DataLoss, "pre-copy target acknowledged unpublished state")
	}
	dropAppliedFrames(state)
	if !state.degraded {
		for _, frame := range state.replay {
			if err := stream.Send(frameRequest(frame)); err != nil {
				closeStream()
				return nil, func() {}, err
			}
		}
	}
	if err := sendCatchupIfReady(stream, state); err != nil {
		closeStream()
		return nil, func() {}, err
	}
	if state.handover != nil {
		if err := stream.Send(handoverRequest(state.handover)); err != nil {
			closeStream()
			return nil, func() {}, err
		}
	}
	return stream, closeStream, nil
}

func (s *RelocationSession) serveStream(
	stream nodev1.NodeService_InternalPrecopyClient,
	state *sourceStreamState,
) error {
	type receiveResult struct {
		response *nodev1.PrecopyResponse
		err      error
	}
	received := make(chan receiveResult, 1)
	go func() {
		for {
			response, err := stream.Recv()
			select {
			case received <- receiveResult{response: response, err: err}:
			case <-s.ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()

	for {
		select {
		case event := <-s.events:
			if err := s.handleSourceEvent(stream, state, event); err != nil {
				return err
			}
		case <-s.overflow:
			if !state.caughtUp {
				failCatchup(state, status.Error(codes.ResourceExhausted, "pre-copy replay buffer is full"))
				return status.Error(codes.ResourceExhausted, "pre-copy replay buffer is full")
			}
			state.degraded = true
			state.replay = nil
			state.replayBytes = 0
		case result := <-received:
			if result.err == nil {
				if err := handleSourceResponse(state, result.response); err != nil {
					return err
				}
				continue
			}
			if errors.Is(result.err, io.EOF) {
				return status.Error(codes.Unavailable, "pre-copy stream closed")
			}
			return result.err
		case <-s.ctx.Done():
			failCatchup(state, status.Error(codes.Canceled, "pre-copy session stopped"))
			failHandover(state, status.Error(codes.Canceled, "pre-copy session stopped"))
			return nil
		}
	}
}

func (s *RelocationSession) handleSourceEvent(
	stream nodev1.NodeService_InternalPrecopyClient,
	state *sourceStreamState,
	event relocationEvent,
) error {
	switch event := event.(type) {
	case relocationFrameEvent:
		if event.frame.GetSequence() != state.highest+1 {
			return status.Error(codes.DataLoss, "pre-copy source frame sequence is not contiguous")
		}
		state.highest = event.frame.GetSequence()
		if state.stopBeforeFrame != nil {
			s.withholdFrame(state)
			return nil
		}
		if state.degraded {
			return nil
		}
		state.replay = append(state.replay, event.frame)
		state.replayBytes += proto.Size(event.frame)
		if state.replayBytes > precopyReplayLimit {
			if !state.caughtUp {
				failCatchup(state, status.Error(codes.ResourceExhausted, "pre-copy replay buffer is full"))
				return status.Error(codes.ResourceExhausted, "pre-copy replay buffer is full")
			}
			state.degraded = true
			state.replay = nil
			state.replayBytes = 0
			return nil
		}
		if err := stream.Send(frameRequest(event.frame)); err != nil {
			return err
		}
		return sendCatchupIfReady(stream, state)
	case relocationCatchupEvent:
		if state.catchupReply != nil || state.caughtUp {
			event.reply <- status.Error(codes.FailedPrecondition, "pre-copy catch-up already requested")
			return nil
		}
		state.catchupThrough = event.through
		state.catchupReply = event.reply
		return sendCatchupIfReady(stream, state)
	case relocationStopBeforeFrameEvent:
		s.armStopBeforeFrame(state, event.count, event.reply)
		return nil
	case relocationHandoverEvent:
		if state.handoverReply != nil {
			event.reply <- status.Error(codes.FailedPrecondition, "pre-copy handover already requested")
			return nil
		}
		state.handover = event.request
		state.handoverReply = event.reply
		return stream.Send(handoverRequest(event.request))
	case relocationCancelEvent:
		_ = stream.Send(&nodev1.PrecopyRequest{Request: &nodev1.PrecopyRequest_Cancel{Cancel: &nodev1.PrecopyCancel{}}})
		event.reply <- struct{}{}
		return errRelocationSessionClosed
	default:
		return status.Error(codes.Internal, "unknown pre-copy source event")
	}
}

func (s *RelocationSession) armStopBeforeFrame(state *sourceStreamState, count int, reply chan uint64) {
	state.stopBeforeFrame = reply
	state.stopRemaining = count
	eventlog.Emit("precopy_stream_stop_armed", "object_kind", s.identity.GetObjectKind(),
		"object_id", s.identity.GetObjectId(), "session_id", s.identity.GetSessionId(),
		"after_sequence", state.highest)
}

func (s *RelocationSession) withholdFrame(state *sourceStreamState) {
	state.degraded = true
	state.replay = nil
	state.replayBytes = 0
	state.stopRemaining--
	if state.stopRemaining == 0 {
		state.stopBeforeFrame <- state.highest
		state.stopBeforeFrame = nil
		eventlog.Emit("precopy_stream_stopped", "object_kind", s.identity.GetObjectKind(),
			"object_id", s.identity.GetObjectId(), "session_id", s.identity.GetSessionId(),
			"sequence", state.highest)
	}
}

func handleSourceResponse(state *sourceStreamState, response *nodev1.PrecopyResponse) error {
	if applied := response.GetAppliedThrough(); applied != nil {
		if applied.GetSequence() < state.applied || applied.GetSequence() > state.highest {
			return status.Error(codes.DataLoss, "pre-copy target returned an invalid acknowledgement")
		}
		state.applied = applied.GetSequence()
		dropAppliedFrames(state)
		return nil
	}
	if done := response.GetCatchupDone(); done != nil {
		if state.catchupReply == nil || done.GetAppliedThrough() < state.catchupThrough {
			return status.Error(codes.DataLoss, "pre-copy target returned an invalid catch-up acknowledgement")
		}
		state.applied = max(state.applied, done.GetAppliedThrough())
		dropAppliedFrames(state)
		state.caughtUp = true
		state.catchupReply <- nil
		state.catchupReply = nil
		state.catchupSent = false
		return nil
	}
	if response.GetHandoverAccepted() != nil {
		if state.handoverReply == nil {
			return status.Error(codes.DataLoss, "pre-copy target accepted an unrequested handover")
		}
		state.handoverReply <- nil
		state.handoverReply = nil
		state.handover = nil
		return nil
	}
	return status.Error(codes.DataLoss, "pre-copy target returned an unexpected response")
}

func sendCatchupIfReady(
	stream nodev1.NodeService_InternalPrecopyClient,
	state *sourceStreamState,
) error {
	if state.catchupReply == nil || state.catchupSent || state.highest < state.catchupThrough {
		return nil
	}
	if err := stream.Send(catchupRequest(state.catchupThrough)); err != nil {
		return err
	}
	state.catchupSent = true
	return nil
}

func (s *RelocationSession) waitDisconnected(state *sourceStreamState, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	for {
		select {
		case event := <-s.events:
			switch event := event.(type) {
			case relocationFrameEvent:
				if event.frame.GetSequence() != state.highest+1 {
					failCatchup(state, status.Error(codes.DataLoss, "pre-copy source frame sequence is not contiguous"))
					return false
				}
				state.highest = event.frame.GetSequence()
				if state.stopBeforeFrame != nil {
					s.withholdFrame(state)
					continue
				}
				if !state.degraded {
					state.replay = append(state.replay, event.frame)
					state.replayBytes += proto.Size(event.frame)
					if state.replayBytes > precopyReplayLimit {
						if !state.caughtUp {
							failCatchup(state, status.Error(codes.ResourceExhausted, "pre-copy replay buffer is full"))
							return false
						}
						state.degraded = true
						state.replay = nil
						state.replayBytes = 0
					}
				}
			case relocationCatchupEvent:
				if state.catchupReply == nil && !state.caughtUp {
					state.catchupThrough = event.through
					state.catchupReply = event.reply
				} else {
					event.reply <- status.Error(codes.FailedPrecondition, "pre-copy catch-up already requested")
				}
			case relocationStopBeforeFrameEvent:
				s.armStopBeforeFrame(state, event.count, event.reply)
			case relocationHandoverEvent:
				state.handover = event.request
				state.handoverReply = event.reply
			case relocationCancelEvent:
				event.reply <- struct{}{}
				return false
			}
		case <-s.overflow:
			if !state.caughtUp {
				failCatchup(state, status.Error(codes.ResourceExhausted, "pre-copy replay buffer is full"))
				return false
			}
			state.degraded = true
			state.replay = nil
			state.replayBytes = 0
		case <-timer.C:
			return true
		case <-s.ctx.Done():
			failCatchup(state, status.Error(codes.Canceled, "pre-copy session stopped"))
			failHandover(state, status.Error(codes.Canceled, "pre-copy session stopped"))
			return false
		}
	}
}

var errRelocationSessionClosed = errors.New("relocation session closed")

func retryablePrecopyError(err error) bool {
	switch status.Code(err) {
	case codes.Canceled:
		return false
	case codes.InvalidArgument, codes.NotFound, codes.AlreadyExists,
		codes.FailedPrecondition, codes.Aborted, codes.DataLoss:
		return false
	default:
		return true
	}
}

func (s *RelocationSession) failPendingEvents(state *sourceStreamState, err error) {
	failCatchup(state, err)
	failHandover(state, err)
	for {
		select {
		case event := <-s.events:
			switch event := event.(type) {
			case relocationCatchupEvent:
				event.reply <- err
			case relocationHandoverEvent:
				event.reply <- err
			case relocationCancelEvent:
				event.reply <- struct{}{}
			}
		default:
			return
		}
	}
}

func dropAppliedFrames(state *sourceStreamState) {
	index := 0
	for index < len(state.replay) && state.replay[index].GetSequence() <= state.applied {
		state.replayBytes -= proto.Size(state.replay[index])
		index++
	}
	state.replay = state.replay[index:]
}

func failCatchup(state *sourceStreamState, err error) {
	if state.catchupReply != nil {
		state.catchupReply <- err
		state.catchupReply = nil
	}
	state.catchupSent = false
}

func failHandover(state *sourceStreamState, err error) {
	if state.handoverReply != nil {
		state.handoverReply <- err
		state.handoverReply = nil
	}
}

func nextPrecopyBackoff(current time.Duration) time.Duration {
	if current <= 0 {
		return precopyReconnectInitial
	}
	return min(current*2, precopyReconnectMaximum)
}

func frameRequest(frame *nodev1.PrecopyFrame) *nodev1.PrecopyRequest {
	return &nodev1.PrecopyRequest{Request: &nodev1.PrecopyRequest_Frame{Frame: frame}}
}

func catchupRequest(sequence uint64) *nodev1.PrecopyRequest {
	return &nodev1.PrecopyRequest{Request: &nodev1.PrecopyRequest_CatchupBarrier{
		CatchupBarrier: &nodev1.PrecopyCatchupBarrier{ThroughSequence: sequence},
	}}
}

func handoverRequest(handover *nodev1.PrecopyHandover) *nodev1.PrecopyRequest {
	return &nodev1.PrecopyRequest{Request: &nodev1.PrecopyRequest_Handover{Handover: handover}}
}

func encodePrecopyFrame(batch storage.ChangeBatch) (*nodev1.PrecopyFrame, error) {
	if batch.Noop || batch.Sequence == 0 {
		return nil, fmt.Errorf("invalid pre-copy frame")
	}
	changes := make(map[string]*nodev1.PrecopyChange, len(batch.Changes))
	for key, change := range batch.Changes {
		encoded := &nodev1.PrecopyChange{Value: append([]byte(nil), change.Value...)}
		switch change.Kind {
		case storage.PutChange:
			encoded.Kind = nodev1.PrecopyChangeKind_PRECOPY_CHANGE_KIND_PUT
		case storage.DeleteChange:
			encoded.Kind = nodev1.PrecopyChangeKind_PRECOPY_CHANGE_KIND_DELETE
		default:
			return nil, fmt.Errorf("invalid pre-copy change")
		}
		changes[key] = encoded
	}
	return &nodev1.PrecopyFrame{Sequence: batch.Sequence, Changes: changes}, nil
}

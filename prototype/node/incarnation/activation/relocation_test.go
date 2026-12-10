package activation

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/object_sdk/storage"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestUploadWorkerAttachesAtDurableBatchBoundary(t *testing.T) {
	objectStore := &blockingObjectStore{
		firstStarted: make(chan struct{}),
		releaseFirst: make(chan struct{}),
	}
	object := New(Config{
		Placement:    &nodev1.Placement{ObjectKind: "counter", ObjectId: 9, ObjectEpoch: 4},
		FenceContext: context.Background(),
		Dependencies: Dependencies{ObjectStore: objectStore, ObjectStoreBucket: "frames"},
	})
	object.uploadBacklog = []storage.ChangeBatch{changeBatch(1)}
	sink := &recordingRelocationSink{}
	drained := make(chan bool, 1)
	go func() { drained <- object.runUploadWorker(time.Hour) }()

	select {
	case <-objectStore.firstStarted:
	case <-time.After(time.Second):
		t.Fatal("backlog upload did not start")
	}
	reply := make(chan uploadControlResult, 1)
	controlSent := make(chan struct{})
	go func() {
		object.uploadControl <- uploadControl{attach: sink, reply: reply}
		close(controlSent)
	}()
	select {
	case <-reply:
		t.Fatal("attachment crossed an in-flight Garage upload")
	case <-time.After(20 * time.Millisecond):
	}
	close(objectStore.releaseFirst)
	<-controlSent
	result := <-reply
	if result.garageThrough != 1 {
		t.Fatalf("garageThrough = %d, want 1", result.garageThrough)
	}

	object.uploadQueue <- changeBatch(2)
	close(object.uploadQueue)
	if !<-drained {
		t.Fatal("upload worker did not drain")
	}
	if sequences := sink.sequences(); len(sequences) != 1 || sequences[0] != 2 {
		t.Fatalf("streamed sequences = %v, want [2]", sequences)
	}
}

func TestUploadWorkerFlushesPartialBatchBeforeAttachment(t *testing.T) {
	objectStore := &blockingObjectStore{
		firstStarted: make(chan struct{}),
		releaseFirst: make(chan struct{}),
	}
	object := New(Config{
		Placement:    &nodev1.Placement{ObjectKind: "counter", ObjectId: 9, ObjectEpoch: 4},
		FenceContext: context.Background(),
		Dependencies: Dependencies{ObjectStore: objectStore, ObjectStoreBucket: "frames"},
	})
	sink := &recordingRelocationSink{}
	drained := make(chan bool, 1)
	go func() { drained <- object.runUploadWorker(time.Hour) }()

	object.uploadQueue <- changeBatch(1)
	deadline := time.Now().Add(time.Second)
	for len(object.uploadQueue) != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if len(object.uploadQueue) != 0 {
		t.Fatal("upload worker did not begin collecting the partial batch")
	}
	reply := make(chan uploadControlResult, 1)
	go func() { object.uploadControl <- uploadControl{attach: sink, reply: reply} }()

	select {
	case <-objectStore.firstStarted:
	case <-time.After(time.Second):
		t.Fatal("attachment did not immediately flush the partial batch")
	}
	select {
	case <-reply:
		t.Fatal("attachment completed before the partial batch became durable")
	default:
	}
	close(objectStore.releaseFirst)
	if result := <-reply; result.garageThrough != 1 {
		t.Fatalf("garageThrough = %d, want 1", result.garageThrough)
	}

	object.uploadQueue <- changeBatch(2)
	close(object.uploadQueue)
	if !<-drained {
		t.Fatal("upload worker did not drain")
	}
	if sequences := sink.sequences(); len(sequences) != 1 || sequences[0] != 2 {
		t.Fatalf("streamed sequences = %v, want [2]", sequences)
	}
}

func TestDetachRelocationClearsOnlyMatchingSession(t *testing.T) {
	object := New(Config{FenceContext: context.Background()})
	first := &RelocationSession{
		events:   make(chan relocationEvent, 1),
		overflow: make(chan struct{}, 1),
	}
	second := &RelocationSession{
		events:   make(chan relocationEvent, 1),
		overflow: make(chan struct{}, 1),
	}
	object.uploadRelocation = second

	object.detachRelocation(first)
	object.publishRelocationBatches([]storage.ChangeBatch{changeBatch(2)})
	if len(second.events) != 1 {
		t.Fatalf("stale detach removed current session; queued events = %d, want 1", len(second.events))
	}
	<-second.events

	object.detachRelocation(second)
	object.publishRelocationBatches([]storage.ChangeBatch{changeBatch(3)})
	if len(second.events) != 0 {
		t.Fatalf("matching detach retained session; queued events = %d, want 0", len(second.events))
	}
}

func TestPassiveRelocationResumeWaitsForOldStreamAndKeepsState(t *testing.T) {
	identity := testPrecopyIdentity()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	session := &PassiveRelocationSession{
		identity: identity,
		ctx:      ctx,
		cancel:   cancel,
		done:     make(chan struct{}),
		prepared: true,
		applied:  identity.GetGarageThrough(),
		values:   map[string][]byte{},
	}
	first, err := session.Attach(identity)
	if err != nil {
		t.Fatalf("Attach(first) error = %v", err)
	}
	frame := &nodev1.PrecopyFrame{Sequence: 3, Changes: map[string]*nodev1.PrecopyChange{
		"value": {Kind: nodev1.PrecopyChangeKind_PRECOPY_CHANGE_KIND_PUT, Value: []byte("three")},
	}}
	if applied, err := session.ApplyFrame(first, frame); err != nil || applied != 3 {
		t.Fatalf("ApplyFrame(first) = (%d, %v), want (3, nil)", applied, err)
	}

	if _, err := session.Attach(identity); status.Code(err) != codes.Unavailable {
		t.Fatalf("concurrent Attach() code = %s, want %s", status.Code(err), codes.Unavailable)
	}
	if applied, err := session.AppliedThrough(first); err != nil || applied != 3 {
		t.Fatalf("AppliedThrough(first) = (%d, %v), want (3, nil)", applied, err)
	}
	session.Detach(first)
	second, err := session.Attach(identity)
	if err != nil {
		t.Fatalf("Attach(resumed) error = %v", err)
	}
	if applied, err := session.AppliedThrough(second); err != nil || applied != 3 {
		t.Fatalf("AppliedThrough(resumed) = (%d, %v), want (3, nil)", applied, err)
	}
}

func TestPassiveRelocationStaleExpiryDoesNotCancelResumedStream(t *testing.T) {
	identity := testPrecopyIdentity()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	session := &PassiveRelocationSession{
		identity: identity,
		ctx:      ctx,
		cancel:   cancel,
		done:     make(chan struct{}),
		prepared: true,
		applied:  identity.GetGarageThrough(),
		values:   map[string][]byte{},
	}
	first, err := session.Attach(identity)
	if err != nil {
		t.Fatalf("Attach(first) error = %v", err)
	}
	session.Detach(first)
	second, err := session.Attach(identity)
	if err != nil {
		t.Fatalf("Attach(second) error = %v", err)
	}

	// Model the stopped first-generation timer callback already being queued.
	session.expire(first)
	if err := session.ctx.Err(); err != nil {
		t.Fatalf("stale expiry canceled resumed session: %v", err)
	}
	if _, err := session.AppliedThrough(second); err != nil {
		t.Fatalf("resumed stream rejected after stale expiry: %v", err)
	}
}

func TestPassiveRelocationRejectsGapAndConflictingDuplicate(t *testing.T) {
	identity := testPrecopyIdentity()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	session := &PassiveRelocationSession{
		identity: identity,
		ctx:      ctx,
		cancel:   cancel,
		done:     make(chan struct{}),
		prepared: true,
		applied:  identity.GetGarageThrough(),
		values:   map[string][]byte{},
	}
	generation, _ := session.Attach(identity)
	gap := &nodev1.PrecopyFrame{Sequence: 4, Changes: map[string]*nodev1.PrecopyChange{}}
	if _, err := session.ApplyFrame(generation, gap); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("gap code = %s, want %s", status.Code(err), codes.FailedPrecondition)
	}
	frame := &nodev1.PrecopyFrame{Sequence: 3, Changes: map[string]*nodev1.PrecopyChange{
		"value": {Kind: nodev1.PrecopyChangeKind_PRECOPY_CHANGE_KIND_PUT, Value: []byte("three")},
	}}
	if _, err := session.ApplyFrame(generation, frame); err != nil {
		t.Fatalf("ApplyFrame() error = %v", err)
	}
	conflict := &nodev1.PrecopyFrame{Sequence: 3, Changes: map[string]*nodev1.PrecopyChange{
		"value": {Kind: nodev1.PrecopyChangeKind_PRECOPY_CHANGE_KIND_PUT, Value: []byte("different")},
	}}
	if _, err := session.ApplyFrame(generation, conflict); status.Code(err) != codes.DataLoss {
		t.Fatalf("conflicting duplicate code = %s, want %s", status.Code(err), codes.DataLoss)
	}
}

func TestPassiveRelocationFenceClearsMaterializedState(t *testing.T) {
	incarnationCtx, fence := context.WithCancel(context.Background())
	session, err := NewPassiveRelocationSession(incarnationCtx, testPrecopyIdentity(), Dependencies{})
	if err != nil {
		t.Fatalf("NewPassiveRelocationSession() error = %v", err)
	}
	session.mu.Lock()
	session.values = map[string][]byte{"secret": []byte("state")}
	session.hasLastFrame = true
	session.mu.Unlock()
	fence()
	select {
	case <-session.Done():
	case <-time.After(time.Second):
		t.Fatal("passive relocation did not stop after incarnation fence")
	}
	session.mu.Lock()
	defer session.mu.Unlock()
	if session.values != nil || session.hasLastFrame {
		t.Fatalf("fenced session retained state: values=%v hasLastFrame=%t", session.values, session.hasLastFrame)
	}
}

func TestPrecopyStopBeforeNextFrameLeavesOneFrameForGarage(t *testing.T) {
	identity := testPrecopyIdentity()
	session := &RelocationSession{identity: identity}
	state := &sourceStreamState{highest: 2, applied: 2, caughtUp: true}
	reply := make(chan uint64, 1)
	if err := session.handleSourceEvent(nil, state, relocationStopBeforeFrameEvent{count: 1, reply: reply}); err != nil {
		t.Fatalf("arm stop before frame: %v", err)
	}
	if err := session.handleSourceEvent(nil, state, relocationFrameEvent{frame: &nodev1.PrecopyFrame{Sequence: 3}}); err != nil {
		t.Fatalf("stop before frame: %v", err)
	}
	if got := <-reply; got != 3 {
		t.Fatalf("withheld sequence = %d, want 3", got)
	}
	if !state.degraded || state.highest != 3 || state.applied != 2 || len(state.replay) != 0 {
		t.Fatalf("stream state after withholding final frame = %+v", state)
	}
	if err := session.handleSourceEvent(nil, state, relocationFrameEvent{frame: &nodev1.PrecopyFrame{Sequence: 4}}); err != nil {
		t.Fatalf("degraded stream accepted another uploaded frame: %v", err)
	}
	if state.applied != 2 || len(state.replay) != 0 {
		t.Fatalf("degraded stream resumed delivery: %+v", state)
	}
}

func TestPrecopyStopBeforeTwoFramesWaitsForBothUploads(t *testing.T) {
	identity := testPrecopyIdentity()
	session := &RelocationSession{identity: identity}
	state := &sourceStreamState{highest: 2, applied: 2, caughtUp: true}
	reply := make(chan uint64, 1)
	if err := session.handleSourceEvent(nil, state, relocationStopBeforeFrameEvent{count: 2, reply: reply}); err != nil {
		t.Fatalf("arm stop before two frames: %v", err)
	}
	if err := session.handleSourceEvent(nil, state, relocationFrameEvent{frame: &nodev1.PrecopyFrame{Sequence: 3}}); err != nil {
		t.Fatalf("withhold first frame: %v", err)
	}
	if len(reply) != 0 || !state.degraded || state.applied != 2 || state.stopRemaining != 1 {
		t.Fatalf("first withheld frame allowed cutover: %+v", state)
	}
	if err := session.handleSourceEvent(nil, state, relocationFrameEvent{frame: &nodev1.PrecopyFrame{Sequence: 4}}); err != nil {
		t.Fatalf("withhold second frame: %v", err)
	}
	if got := <-reply; got != 4 {
		t.Fatalf("last withheld sequence = %d, want 4", got)
	}
	if state.stopBeforeFrame != nil || state.applied != 2 || len(state.replay) != 0 {
		t.Fatalf("stream retained withheld frames: %+v", state)
	}
}

func TestPassiveRelocationHandoverRequiresStreamThroughFinalSequence(t *testing.T) {
	identity := testPrecopyIdentity()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	session := &PassiveRelocationSession{
		identity: identity,
		ctx:      ctx,
		cancel:   cancel,
		done:     make(chan struct{}),
		prepared: true,
		applied:  identity.GetGarageThrough(),
		values:   map[string][]byte{},
	}
	generation, err := session.Attach(identity)
	if err != nil {
		t.Fatalf("Attach() error = %v", err)
	}
	handover := testPrecopyHandover(identity, 3)
	if _, err := session.CompleteHandover(generation, handover); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("incomplete handover code = %s, want %s", status.Code(err), codes.FailedPrecondition)
	}
}

func TestPassiveRelocationHandoverRequiresGarageThroughFinalSequence(t *testing.T) {
	identity := testPrecopyIdentity()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	session := &PassiveRelocationSession{
		identity: identity,
		ctx:      ctx,
		cancel:   cancel,
		done:     make(chan struct{}),
		prepared: true,
		applied:  3,
		values:   map[string][]byte{},
	}
	generation, err := session.Attach(identity)
	if err != nil {
		t.Fatalf("Attach() error = %v", err)
	}
	handover := testPrecopyHandover(identity, 3)
	handover.Proof.GarageThrough = 2
	if _, err := session.CompleteHandover(generation, handover); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("incomplete Garage proof code = %s, want %s", status.Code(err), codes.FailedPrecondition)
	}
}

func TestPassiveRelocationHandoverDoesNotReadSourcePostgres(t *testing.T) {
	identity := testPrecopyIdentity()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	release := make(chan struct{})
	close(release)
	session := &PassiveRelocationSession{
		identity: identity,
		dependencies: Dependencies{
			ObjectStore: &blockingObjectStore{
				firstStarted: make(chan struct{}),
				releaseFirst: release,
			},
			ObjectStoreBucket: "frames",
		},
		ctx:      ctx,
		cancel:   cancel,
		done:     make(chan struct{}),
		prepared: true,
		applied:  3,
		values:   map[string][]byte{"value": []byte("three")},
	}
	generation, err := session.Attach(identity)
	if err != nil {
		t.Fatalf("Attach() error = %v", err)
	}
	prepared, err := session.CompleteHandover(generation, testPrecopyHandover(identity, 3))
	if err != nil {
		t.Fatalf("CompleteHandover() error = %v", err)
	}
	if prepared.Proof.GetFinalSequence() != 3 {
		t.Fatalf("prepared final sequence = %d, want 3", prepared.Proof.GetFinalSequence())
	}
	if got := session.dependencies.ObjectStore.(*blockingObjectStore).putCount(); got != 0 {
		t.Fatalf("CompleteHandover() uploaded %d successor checkpoints before activation validation, want 0", got)
	}
}

func TestRelocationSessionReconnectsAndReplaysUnacknowledgedFrame(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen() error = %v", err)
	}
	server := grpc.NewServer()
	target := &reconnectingPrecopyServer{replayed: make(chan uint64, 1)}
	nodev1.RegisterNodeServiceServer(server, target)
	go server.Serve(listener) //nolint:errcheck
	defer server.Stop()

	activation := New(Config{
		Placement: &nodev1.Placement{
			RuntimeId: "source", LeaseId: 10, ClusterId: "eu", ObjectEpoch: 4,
			ObjectKind: "counter", ObjectId: 9,
		},
		FenceContext: context.Background(),
	})
	session, err := newRelocationSession(activation, &nodev1.Placement{
		RuntimeId: "target", LeaseId: 20, ClusterId: "us", ObjectEpoch: 5,
		RuntimeAddress:            "passthrough:///" + listener.Addr().String(),
		RecoverySourceObjectEpoch: 4, RecoverySourceClusterId: "eu",
		ObjectKind: "counter", ObjectId: 9,
	})
	if err != nil {
		t.Fatalf("newRelocationSession() error = %v", err)
	}
	session.Start(2)
	defer session.Close()
	catchup := session.StartCatchup(3)
	// Request the boundary before its frame reaches the stream worker. The
	// barrier must wait and be sent after frame 3, not overtake it.
	session.Publish(changeBatch(3))
	select {
	case err := <-catchup:
		if err != nil {
			t.Fatalf("catch-up error = %v", err)
		}
	case <-time.After(5 * time.Second):
		target.mu.Lock()
		streams := target.streams
		target.mu.Unlock()
		t.Fatalf("pre-copy session did not reconnect after %d streams", streams)
	}
	select {
	case sequence := <-target.replayed:
		if sequence != 3 {
			t.Fatalf("replayed sequence = %d, want 3", sequence)
		}
	case <-time.After(time.Second):
		t.Fatal("target did not observe replayed frame")
	}
}

func TestRelocationSessionTerminalFailureCancelsSession(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen() error = %v", err)
	}
	server := grpc.NewServer()
	nodev1.RegisterNodeServiceServer(server, terminalPrecopyServer{})
	go server.Serve(listener) //nolint:errcheck
	defer server.Stop()

	object := New(Config{
		Placement: &nodev1.Placement{
			RuntimeId: "source", LeaseId: 10, ClusterId: "eu", ObjectEpoch: 4,
			ObjectKind: "counter", ObjectId: 9,
		},
		FenceContext: context.Background(),
	})
	session, err := newRelocationSession(object, &nodev1.Placement{
		RuntimeId: "target", LeaseId: 20, ClusterId: "us", ObjectEpoch: 5,
		RuntimeAddress:            "passthrough:///" + listener.Addr().String(),
		RecoverySourceObjectEpoch: 4, RecoverySourceClusterId: "eu",
		ObjectKind: "counter", ObjectId: 9,
	})
	if err != nil {
		t.Fatalf("newRelocationSession() error = %v", err)
	}
	session.Start(2)
	select {
	case <-session.done:
	case <-time.After(time.Second):
		t.Fatal("terminal stream failure did not stop worker")
	}
	if session.ctx.Err() == nil {
		t.Fatal("terminal stream failure left session context active")
	}
}

func testPrecopyIdentity() *nodev1.PrecopyIdentity {
	return &nodev1.PrecopyIdentity{
		SessionId: "session", ObjectKind: "counter", ObjectId: 9,
		SourceRuntimeId: "source", SourceLeaseId: 10, SourceClusterId: "eu", SourceObjectEpoch: 4,
		TargetRuntimeId: "target", TargetLeaseId: 20, TargetClusterId: "us", TargetObjectEpoch: 5,
		GarageThrough: 2,
	}
}

func testPrecopyHandover(identity *nodev1.PrecopyIdentity, finalSequence uint64) *nodev1.PrecopyHandover {
	return &nodev1.PrecopyHandover{
		Placement: &nodev1.Placement{
			RuntimeId: identity.GetTargetRuntimeId(), LeaseId: identity.GetTargetLeaseId(),
			ClusterId: identity.GetTargetClusterId(), ObjectEpoch: identity.GetTargetObjectEpoch(),
			RecoverySourceObjectEpoch: identity.GetSourceObjectEpoch(),
			RecoverySourceClusterId:   identity.GetSourceClusterId(),
			ObjectKind:                identity.GetObjectKind(), ObjectId: identity.GetObjectId(),
		},
		Proof: &nodev1.CompletedHandover{
			SessionId:       identity.GetSessionId(),
			SourceRuntimeId: identity.GetSourceRuntimeId(), SourceLeaseId: identity.GetSourceLeaseId(),
			SourceObjectEpoch: identity.GetSourceObjectEpoch(),
			TargetRuntimeId:   identity.GetTargetRuntimeId(), TargetLeaseId: identity.GetTargetLeaseId(),
			TargetObjectEpoch: identity.GetTargetObjectEpoch(), FinalSequence: finalSequence,
			GarageThrough: finalSequence,
		},
	}
}

type recordingRelocationSink struct {
	mu     sync.Mutex
	frames []storage.ChangeBatch
}

type reconnectingPrecopyServer struct {
	nodev1.UnimplementedNodeServiceServer
	mu       sync.Mutex
	streams  int
	replayed chan uint64
}

type terminalPrecopyServer struct {
	nodev1.UnimplementedNodeServiceServer
}

func (terminalPrecopyServer) InternalPrecopy(stream nodev1.NodeService_InternalPrecopyServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	return status.Error(codes.InvalidArgument, "injected terminal failure")
}

func (s *reconnectingPrecopyServer) InternalPrecopy(stream nodev1.NodeService_InternalPrecopyServer) error {
	handshake, err := stream.Recv()
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.streams++
	streamNumber := s.streams
	s.mu.Unlock()
	if streamNumber == 1 {
		if handshake.GetStart() == nil {
			return status.Error(codes.InvalidArgument, "first stream did not start")
		}
		if err := stream.Send(&nodev1.PrecopyResponse{Response: &nodev1.PrecopyResponse_BaselineReady{
			BaselineReady: &nodev1.PrecopyBaselineReady{AppliedThrough: 2},
		}}); err != nil {
			return err
		}
		request, err := stream.Recv()
		if err != nil {
			return err
		}
		if request.GetFrame().GetSequence() != 3 {
			return status.Error(codes.DataLoss, "first stream did not receive frame 3")
		}
		return status.Error(codes.Unavailable, "injected disconnect before acknowledgement")
	}
	if handshake.GetResume() == nil {
		return status.Error(codes.InvalidArgument, "replacement stream did not resume")
	}
	if err := stream.Send(&nodev1.PrecopyResponse{Response: &nodev1.PrecopyResponse_ResumeFrom{
		ResumeFrom: &nodev1.PrecopyResumeFrom{AppliedThrough: 2},
	}}); err != nil {
		return err
	}
	request, err := stream.Recv()
	if err != nil {
		return err
	}
	sequence := request.GetFrame().GetSequence()
	s.replayed <- sequence
	if err := stream.Send(&nodev1.PrecopyResponse{Response: &nodev1.PrecopyResponse_AppliedThrough{
		AppliedThrough: &nodev1.PrecopyAppliedThrough{Sequence: sequence},
	}}); err != nil {
		return err
	}
	request, err = stream.Recv()
	if err != nil {
		return err
	}
	through := request.GetCatchupBarrier().GetThroughSequence()
	return stream.Send(&nodev1.PrecopyResponse{Response: &nodev1.PrecopyResponse_CatchupDone{
		CatchupDone: &nodev1.PrecopyCatchupDone{AppliedThrough: through},
	}})
}

func (s *recordingRelocationSink) Publish(frame storage.ChangeBatch) {
	s.mu.Lock()
	s.frames = append(s.frames, frame)
	s.mu.Unlock()
}

func (s *recordingRelocationSink) sequences() []uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	sequences := make([]uint64, len(s.frames))
	for index, frame := range s.frames {
		sequences[index] = frame.Sequence
	}
	return sequences
}

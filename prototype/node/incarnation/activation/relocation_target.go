package activation

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strconv"
	"sync"
	"time"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/etcdmodel"
	"prototype/internal/eventlog"
	"prototype/internal/failpoint"
	"prototype/internal/object_sdk/storage"

	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const passiveRelocationExpiry = 30 * time.Second

type BaselineLoader struct {
	loads singleflight.Group
}

func NewBaselineLoader() *BaselineLoader { return &BaselineLoader{} }

func (l *BaselineLoader) Load(
	ctx context.Context,
	key string,
	load func() (recoveredState, error),
) (recoveredState, error) {
	result := l.loads.DoChan(key, func() (any, error) {
		return load()
	})
	select {
	case <-ctx.Done():
		return recoveredState{}, ctx.Err()
	case result := <-result:
		if result.Err != nil {
			return recoveredState{}, result.Err
		}
		state := result.Val.(recoveredState)
		state.Values = cloneValues(state.Values)
		return state, nil
	}
}

// PreparedRelocation is a session-bound startup hint. It is never ownership
// evidence by itself; the activation still validates its committed assignment.
type PreparedRelocation struct {
	Identity *nodev1.PrecopyIdentity
	Proof    *nodev1.CompletedHandover
	Values   map[string][]byte
}

func clonePreparedRelocation(prepared *PreparedRelocation) *PreparedRelocation {
	if prepared == nil {
		return nil
	}
	cloned := &PreparedRelocation{Values: cloneValues(prepared.Values)}
	if prepared.Identity != nil {
		cloned.Identity = proto.Clone(prepared.Identity).(*nodev1.PrecopyIdentity)
	}
	if prepared.Proof != nil {
		cloned.Proof = proto.Clone(prepared.Proof).(*nodev1.CompletedHandover)
	}
	return cloned
}

func preparedRelocationMatches(prepared *PreparedRelocation, placement *nodev1.Placement) bool {
	if prepared == nil || prepared.Identity == nil || prepared.Proof == nil || placement == nil {
		return false
	}
	identity := prepared.Identity
	proof := prepared.Proof
	return identity.GetObjectKind() == placement.GetObjectKind() &&
		identity.GetObjectId() == placement.GetObjectId() &&
		identity.GetTargetRuntimeId() == placement.GetRuntimeId() &&
		identity.GetTargetLeaseId() == placement.GetLeaseId() &&
		identity.GetTargetClusterId() == placement.GetClusterId() &&
		identity.GetTargetObjectEpoch() == placement.GetObjectEpoch() &&
		identity.GetSourceObjectEpoch() == placement.GetRecoverySourceObjectEpoch() &&
		identity.GetSourceClusterId() == placement.GetRecoverySourceClusterId() &&
		proof.GetSessionId() == identity.GetSessionId() &&
		proof.GetFinalSequence() >= identity.GetGarageThrough() &&
		proof.GetGarageThrough() == proof.GetFinalSequence()
}

func precopyIdentityMatchesCommittedSource(
	identity *nodev1.PrecopyIdentity,
	placement *nodev1.Placement,
	source etcdmodel.ObjectEpochRecord,
) bool {
	return precopyIdentityMatchesPlacement(identity, placement) &&
		identity.GetSourceRuntimeId() == source.RuntimeID &&
		identity.GetSourceLeaseId() == source.RuntimeLeaseID &&
		identity.GetSourceClusterId() == source.ClusterID
}

func precopyIdentityMatchesPlacement(
	identity *nodev1.PrecopyIdentity,
	placement *nodev1.Placement,
) bool {
	return identity != nil && placement != nil &&
		identity.GetObjectKind() == placement.GetObjectKind() &&
		identity.GetObjectId() == placement.GetObjectId() &&
		identity.GetTargetRuntimeId() == placement.GetRuntimeId() &&
		identity.GetTargetLeaseId() == placement.GetLeaseId() &&
		identity.GetTargetClusterId() == placement.GetClusterId() &&
		identity.GetTargetObjectEpoch() == placement.GetObjectEpoch() &&
		identity.GetSourceObjectEpoch() == placement.GetRecoverySourceObjectEpoch() &&
		identity.GetSourceClusterId() == placement.GetRecoverySourceClusterId()
}

type PassiveRelocationSession struct {
	mu           sync.Mutex
	identity     *nodev1.PrecopyIdentity
	dependencies Dependencies
	baselineCtx  context.Context
	ctx          context.Context
	cancel       context.CancelFunc
	done         chan struct{}
	closeOnce    sync.Once
	generation   uint64
	attached     bool
	expiry       *time.Timer
	prepared     bool
	applied      uint64
	values       map[string][]byte
	lastFrame    uint64
	lastDigest   [sha256.Size]byte
	hasLastFrame bool
}

func NewPassiveRelocationSession(
	incarnationCtx context.Context,
	identity *nodev1.PrecopyIdentity,
	dependencies Dependencies,
) (*PassiveRelocationSession, error) {
	if err := validatePrecopyIdentity(identity); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(incarnationCtx)
	session := &PassiveRelocationSession{
		identity:     proto.Clone(identity).(*nodev1.PrecopyIdentity),
		dependencies: dependencies,
		baselineCtx:  incarnationCtx,
		ctx:          ctx,
		cancel:       cancel,
		done:         make(chan struct{}),
		applied:      identity.GetGarageThrough(),
	}
	go func() {
		<-ctx.Done()
		session.mu.Lock()
		if session.expiry != nil {
			session.expiry.Stop()
		}
		session.attached = false
		session.values = nil
		session.hasLastFrame = false
		session.mu.Unlock()
		session.closeOnce.Do(func() { close(session.done) })
	}()
	return session, nil
}

func (s *PassiveRelocationSession) Identity() *nodev1.PrecopyIdentity {
	return proto.Clone(s.identity).(*nodev1.PrecopyIdentity)
}

func (s *PassiveRelocationSession) MatchesPlacement(placement *nodev1.Placement) bool {
	return precopyIdentityMatchesPlacement(s.identity, placement)
}

func (s *PassiveRelocationSession) recoverySnapshot(
	placement *nodev1.Placement,
	source etcdmodel.ObjectEpochRecord,
) (recoveredState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// prepared means the Garage baseline was materialized and ApplyFrame only
	// advances applied contiguously. The source's immutable final sequence is
	// still authoritative: this snapshot is only a prefix of that state.
	if !s.prepared || s.values == nil || s.applied > source.FinalSequence ||
		!precopyIdentityMatchesCommittedSource(s.identity, placement, source) {
		return recoveredState{}, false
	}
	return recoveredState{
		ObjectEpoch: s.identity.GetSourceObjectEpoch(),
		Sequence:    s.applied,
		Values:      cloneValues(s.values),
	}, true
}

func (s *PassiveRelocationSession) Done() <-chan struct{} { return s.done }

func (s *PassiveRelocationSession) Close() {
	s.cancel()
	s.mu.Lock()
	if s.expiry != nil {
		s.expiry.Stop()
	}
	s.values = nil
	s.hasLastFrame = false
	s.mu.Unlock()
}

func (s *PassiveRelocationSession) Attach(identity *nodev1.PrecopyIdentity) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx.Err() != nil {
		return 0, status.Error(codes.NotFound, "pre-copy session expired")
	}
	if !proto.Equal(s.identity, identity) {
		return 0, status.Error(codes.FailedPrecondition, "pre-copy session identity changed")
	}
	if s.attached {
		return 0, status.Error(codes.Unavailable, "previous pre-copy stream is still attached")
	}
	if s.expiry != nil {
		s.expiry.Stop()
		s.expiry = nil
	}
	s.generation++
	s.attached = true
	return s.generation, nil
}

func (s *PassiveRelocationSession) Detach(generation uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if generation != s.generation || !s.attached || s.ctx.Err() != nil {
		return
	}
	s.attached = false
	s.expiry = time.AfterFunc(passiveRelocationExpiry, func() {
		s.expire(generation)
	})
}

func (s *PassiveRelocationSession) expire(generation uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if generation != s.generation || s.attached || s.ctx.Err() != nil {
		return
	}
	s.expiry = nil
	s.cancel()
}

func (s *PassiveRelocationSession) PrepareBaseline(generation uint64) (applied uint64, err error) {
	desiredSequence := s.identity.GetGarageThrough()
	total := s.startTargetStage("prepare_baseline")
	defer func() {
		total.End(err, "garage_through", desiredSequence, "applied_through", applied)
	}()
	s.mu.Lock()
	defer s.mu.Unlock()
	if err = s.checkGeneration(generation); err != nil {
		return 0, err
	}
	if s.prepared {
		return s.applied, nil
	}
	helper := &Activation{
		objectStore:       s.dependencies.ObjectStore,
		objectStoreBucket: s.dependencies.ObjectStoreBucket,
	}
	load := func() (recoveredState, error) {
		var checkpoint *recoveredState
		if s.dependencies.Checkpoints != nil {
			epoch, sequence, values, ok := s.dependencies.Checkpoints.Get(
				s.identity.GetObjectKind(),
				s.identity.GetObjectId(),
			)
			if ok && (epoch < s.identity.GetSourceObjectEpoch() ||
				epoch == s.identity.GetSourceObjectEpoch() && sequence <= desiredSequence) {
				checkpoint = &recoveredState{
					ObjectEpoch: epoch,
					Sequence:    sequence,
					Values:      values,
				}
			}
		}
		download := s.startTargetStage("download_garage_baseline")
		garage, err := helper.readGarageLogFrom(
			s.baselineCtx,
			s.identity.GetObjectKind(),
			s.identity.GetObjectId(),
			checkpoint,
		)
		download.End(err,
			"checkpoint_epoch", garage.checkpoint.ObjectEpoch,
			"checkpoint_sequence", garage.checkpoint.Sequence,
			"garage_through", desiredSequence,
		)
		if err != nil {
			return recoveredState{}, status.Error(codes.Unavailable, "download pre-copy Garage prefix")
		}
		materialize := s.startTargetStage("materialize_baseline")
		recovered, _, err := materializeGarageLog(garage, s.identity.GetSourceObjectEpoch(), desiredSequence, nil)
		materialize.End(err, "garage_through", desiredSequence)
		if err != nil {
			return recoveredState{}, status.Error(codes.DataLoss, "pre-copy Garage prefix is incomplete")
		}
		if s.dependencies.Checkpoints != nil {
			s.dependencies.Checkpoints.Put(
				s.identity.GetObjectKind(),
				s.identity.GetObjectId(),
				s.identity.GetSourceObjectEpoch(),
				recovered.Sequence,
				recovered.Values,
			)
		}
		return recovered, nil
	}
	var recovered recoveredState
	loadStage := s.startTargetStage("load_baseline")
	if s.dependencies.Baselines == nil {
		recovered, err = load()
	} else {
		key := fmt.Sprintf("%s/%d/%d", s.identity.GetObjectKind(), s.identity.GetObjectId(),
			s.identity.GetSourceObjectEpoch())
		recovered, err = s.dependencies.Baselines.Load(s.ctx, key, load)
		if err == nil && recovered.Sequence != desiredSequence {
			recovered, err = load()
		}
	}
	loadStage.End(err, "shared_loader", s.dependencies.Baselines != nil)
	if err != nil {
		return 0, err
	}
	if s.dependencies.Pool != nil {
		prepare := s.startTargetStage("prepare_local_epoch")
		target := &nodev1.Placement{
			ObjectKind:  s.identity.GetObjectKind(),
			ObjectId:    s.identity.GetObjectId(),
			ObjectEpoch: s.identity.GetTargetObjectEpoch(),
		}
		alreadyExisted, err := ensurePassiveLocalEpoch(s.baselineCtx, s.dependencies.Pool, target)
		prepare.End(err, "already_existed", alreadyExisted)
		if err != nil {
			return 0, runtimeOpenPostgresError(s.baselineCtx, err)
		}
	}
	s.values = recovered.Values
	s.prepared = true
	s.dependencies.Failpoints.Hit(failpoint.PrecopyAfterPassivePrepare,
		"object_kind", s.identity.GetObjectKind(),
		"object_id", s.identity.GetObjectId(),
		"object_epoch", s.identity.GetTargetObjectEpoch(),
		"target_runtime_id", s.identity.GetTargetRuntimeId(),
		"target_cluster_id", s.identity.GetTargetClusterId(),
		"serving_lease_id", s.identity.GetTargetLeaseId(),
		"incarnation_id", s.identity.GetTargetRuntimeId()+":"+strconv.FormatInt(s.identity.GetTargetLeaseId(), 10),
		"session_id", s.identity.GetSessionId(),
	)
	return s.applied, nil
}

func (s *PassiveRelocationSession) startTargetStage(stage string) *eventlog.TimedEvent {
	return eventlog.StartTimed("precopy_target_stage",
		"mode", "precopy",
		"session_id", s.identity.GetSessionId(),
		"object_kind", s.identity.GetObjectKind(),
		"object_id", s.identity.GetObjectId(),
		"source_runtime_id", s.identity.GetSourceRuntimeId(),
		"source_cluster_id", s.identity.GetSourceClusterId(),
		"source_epoch", s.identity.GetSourceObjectEpoch(),
		"target_runtime_id", s.identity.GetTargetRuntimeId(),
		"target_cluster_id", s.identity.GetTargetClusterId(),
		"target_epoch", s.identity.GetTargetObjectEpoch(),
		"stage", stage,
	)
}

func (s *PassiveRelocationSession) AppliedThrough(generation uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkGeneration(generation); err != nil {
		return 0, err
	}
	if !s.prepared {
		return 0, status.Error(codes.FailedPrecondition, "pre-copy baseline is not materialized")
	}
	return s.applied, nil
}

func (s *PassiveRelocationSession) ApplyFrame(
	generation uint64,
	frame *nodev1.PrecopyFrame,
) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkGeneration(generation); err != nil {
		return 0, err
	}
	if !s.prepared || frame == nil || frame.GetSequence() == 0 {
		return 0, status.Error(codes.FailedPrecondition, "pre-copy frame arrived before its baseline")
	}
	changes, err := decodePrecopyChanges(frame.GetChanges())
	if err != nil {
		return 0, err
	}
	digest, err := digestPrecopyFrame(frame)
	if err != nil {
		return 0, err
	}
	if frame.GetSequence() <= s.applied {
		if !s.hasLastFrame || frame.GetSequence() != s.lastFrame {
			return 0, status.Error(codes.FailedPrecondition, "pre-copy frame precedes streamed suffix")
		}
		if digest != s.lastDigest {
			return 0, status.Error(codes.DataLoss, "duplicate pre-copy frame contains different changes")
		}
		return s.applied, nil
	}
	if frame.GetSequence() != s.applied+1 {
		return 0, status.Error(codes.FailedPrecondition, "pre-copy frame sequence has a gap")
	}
	if err := applyChanges(s.values, frame.GetSequence(), changes); err != nil {
		return 0, status.Error(codes.DataLoss, "apply pre-copy frame")
	}
	s.applied = frame.GetSequence()
	s.lastFrame = frame.GetSequence()
	s.lastDigest = digest
	s.hasLastFrame = true
	return s.applied, nil
}

func (s *PassiveRelocationSession) Catchup(
	generation uint64,
	through uint64,
) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkGeneration(generation); err != nil {
		return 0, err
	}
	if through > s.applied {
		return 0, status.Error(codes.FailedPrecondition, "pre-copy catch-up barrier has not been applied")
	}
	return s.applied, nil
}

func (s *PassiveRelocationSession) CompleteHandover(
	generation uint64,
	handover *nodev1.PrecopyHandover,
) (*PreparedRelocation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkGeneration(generation); err != nil {
		return nil, err
	}
	if err := validateHandover(s.identity, handover); err != nil {
		return nil, err
	}
	proof := handover.GetProof()
	if s.applied != proof.GetFinalSequence() {
		return nil, status.Error(codes.FailedPrecondition, "pre-copy target has not received the sealed final sequence")
	}
	return &PreparedRelocation{
		Identity: proto.Clone(s.identity).(*nodev1.PrecopyIdentity),
		Proof:    proto.Clone(proof).(*nodev1.CompletedHandover),
		Values:   cloneValues(s.values),
	}, nil
}

func (s *PassiveRelocationSession) checkGeneration(generation uint64) error {
	if s.ctx.Err() != nil {
		return status.Error(codes.NotFound, "pre-copy session expired")
	}
	if generation != s.generation || !s.attached {
		return status.Error(codes.Aborted, "pre-copy stream was superseded")
	}
	return nil
}

func validatePrecopyIdentity(identity *nodev1.PrecopyIdentity) error {
	if identity == nil || identity.GetSessionId() == "" || identity.GetObjectKind() == "" ||
		identity.GetSourceRuntimeId() == "" || identity.GetSourceLeaseId() <= 0 ||
		identity.GetSourceClusterId() == "" || identity.GetSourceObjectEpoch() == 0 ||
		identity.GetTargetRuntimeId() == "" || identity.GetTargetLeaseId() <= 0 ||
		identity.GetTargetClusterId() == "" ||
		identity.GetTargetObjectEpoch() != identity.GetSourceObjectEpoch()+1 {
		return status.Error(codes.InvalidArgument, "pre-copy identity is invalid")
	}
	return nil
}

func validateHandover(identity *nodev1.PrecopyIdentity, handover *nodev1.PrecopyHandover) error {
	if handover == nil || handover.GetPlacement() == nil || handover.GetProof() == nil {
		return status.Error(codes.InvalidArgument, "pre-copy handover is incomplete")
	}
	placement := handover.GetPlacement()
	proof := handover.GetProof()
	if placement.GetRuntimeId() != identity.GetTargetRuntimeId() ||
		placement.GetLeaseId() != identity.GetTargetLeaseId() ||
		placement.GetClusterId() != identity.GetTargetClusterId() ||
		placement.GetObjectEpoch() != identity.GetTargetObjectEpoch() ||
		placement.GetObjectKind() != identity.GetObjectKind() ||
		placement.GetObjectId() != identity.GetObjectId() ||
		placement.GetRecoverySourceObjectEpoch() != identity.GetSourceObjectEpoch() ||
		placement.GetRecoverySourceClusterId() != identity.GetSourceClusterId() ||
		proof.GetSessionId() != identity.GetSessionId() ||
		proof.GetSourceRuntimeId() != identity.GetSourceRuntimeId() ||
		proof.GetSourceLeaseId() != identity.GetSourceLeaseId() ||
		proof.GetSourceObjectEpoch() != identity.GetSourceObjectEpoch() ||
		proof.GetTargetRuntimeId() != identity.GetTargetRuntimeId() ||
		proof.GetTargetLeaseId() != identity.GetTargetLeaseId() ||
		proof.GetTargetObjectEpoch() != identity.GetTargetObjectEpoch() ||
		proof.GetGarageThrough() != proof.GetFinalSequence() {
		return status.Error(codes.FailedPrecondition, "pre-copy handover does not match its session")
	}
	return nil
}

func decodePrecopyChanges(encoded map[string]*nodev1.PrecopyChange) (map[string]storage.Change, error) {
	changes := make(map[string]storage.Change, len(encoded))
	for key, change := range encoded {
		if change == nil {
			return nil, status.Error(codes.InvalidArgument, "pre-copy change is absent")
		}
		decoded := storage.Change{Value: append([]byte(nil), change.GetValue()...)}
		switch change.GetKind() {
		case nodev1.PrecopyChangeKind_PRECOPY_CHANGE_KIND_PUT:
			decoded.Kind = storage.PutChange
		case nodev1.PrecopyChangeKind_PRECOPY_CHANGE_KIND_DELETE:
			decoded.Kind = storage.DeleteChange
		default:
			return nil, status.Error(codes.InvalidArgument, "pre-copy change kind is invalid")
		}
		changes[key] = decoded
	}
	return changes, nil
}

func digestPrecopyFrame(frame *nodev1.PrecopyFrame) ([sha256.Size]byte, error) {
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(frame)
	if err != nil {
		return [sha256.Size]byte{}, status.Error(codes.InvalidArgument, "encode pre-copy frame digest")
	}
	return sha256.Sum256(encoded), nil
}

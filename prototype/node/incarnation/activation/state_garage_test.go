package activation

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/object_sdk/storage"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func TestMaterializeEpochMergesIdenticalDuplicateFrames(t *testing.T) {
	checkpoint := recoveredState{
		ObjectEpoch: 7,
		Values:      map[string][]byte{"x": []byte("old")},
	}
	garageFrames := map[uint64]map[string]storage.Change{
		1: {"x": {Kind: storage.PutChange, Value: []byte("4")}},
		2: {"y": {Kind: storage.PutChange, Value: []byte("5")}},
	}
	postgresFrames := []storage.ChangeBatch{
		{Sequence: 2, Changes: map[string]storage.Change{"y": {Kind: storage.PutChange, Value: []byte("5")}}},
		{Sequence: 3, Changes: map[string]storage.Change{"x": {Kind: storage.DeleteChange}}},
	}

	state, err := materializeEpoch(checkpoint, garageFrames, postgresFrames, 3)
	if err != nil {
		t.Fatalf("materializeEpoch() error = %v", err)
	}
	if state.ObjectEpoch != 7 || state.Sequence != 3 {
		t.Fatalf("materializeEpoch() identity = epoch %d sequence %d, want epoch 7 sequence 3",
			state.ObjectEpoch, state.Sequence)
	}
	if _, found := state.Values["x"]; found {
		t.Fatal("materializeEpoch() retained deleted value x")
	}
	if got := string(state.Values["y"]); got != "5" {
		t.Fatalf("materializeEpoch() y = %q, want 5", got)
	}
}

func TestMaterializeEpochRejectsConflictingDuplicateFrame(t *testing.T) {
	garageFrames := map[uint64]map[string]storage.Change{
		1: {"x": {Kind: storage.PutChange, Value: []byte("4")}},
	}
	postgresFrames := []storage.ChangeBatch{
		{Sequence: 1, Changes: map[string]storage.Change{"x": {Kind: storage.PutChange, Value: []byte("9")}}},
	}

	_, err := materializeEpoch(
		recoveredState{ObjectEpoch: 1, Values: map[string][]byte{}},
		garageFrames,
		postgresFrames,
		1,
	)
	if err == nil || !strings.Contains(err.Error(), "different changes") {
		t.Fatalf("materializeEpoch() error = %v, want conflicting duplicate error", err)
	}
}

func TestMaterializeEpochRejectsSequenceGap(t *testing.T) {
	_, err := materializeEpoch(
		recoveredState{ObjectEpoch: 1, Values: map[string][]byte{}},
		map[uint64]map[string]storage.Change{
			2: {"x": {Kind: storage.PutChange, Value: []byte("4")}},
		},
		nil,
		2,
	)
	if err == nil || !strings.Contains(err.Error(), "sequence 1") {
		t.Fatalf("materializeEpoch() error = %v, want sequence gap error", err)
	}
}

func TestMaterializeGarageLogReplaysAcrossEpochSequenceReset(t *testing.T) {
	log := garageLog{
		checkpoint: recoveredState{
			ObjectEpoch: 4,
			Sequence:    1,
			Values:      map[string][]byte{"value": {1}},
		},
		frames: map[uint64]map[uint64]map[string]storage.Change{
			4: {
				2: {"value": {Kind: storage.PutChange, Value: []byte{2}}},
			},
			5: {
				1: {"value": {Kind: storage.PutChange, Value: []byte{3}}},
				2: {"value": {Kind: storage.PutChange, Value: []byte{4}}},
			},
		},
	}

	state, applied, err := materializeGarageLog(log, 5, 2, nil)
	if err != nil {
		t.Fatalf("materializeGarageLog() error = %v", err)
	}
	if state.ObjectEpoch != 5 || state.Sequence != 2 || state.Values["value"][0] != 4 || applied != 3 {
		t.Fatalf("materializeGarageLog() = epoch %d sequence %d value %v applied %d; want epoch 5 sequence 2 value [4] applied 3",
			state.ObjectEpoch, state.Sequence, state.Values["value"], applied)
	}
}

func TestGarageContiguousStateStopsBeforeGap(t *testing.T) {
	log := garageLog{
		checkpoint: recoveredState{ObjectEpoch: 3, Values: map[string][]byte{}},
		frames: map[uint64]map[uint64]map[string]storage.Change{
			3: {
				1: {"x": {Kind: storage.PutChange, Value: []byte("1")}},
				3: {"x": {Kind: storage.PutChange, Value: []byte("3")}},
			},
		},
	}
	head := contiguousEpochHead(log.frames[3], 0)
	state, _, err := materializeGarageLog(log, 3, head, nil)
	if err != nil {
		t.Fatalf("garageContiguousState() error = %v", err)
	}
	if state.Sequence != 1 || string(state.Values["x"]) != "1" {
		t.Fatalf("garageContiguousState() = sequence %d, x=%q; want sequence 1, x=1",
			state.Sequence, state.Values["x"])
	}
}

func TestReadGarageEpochFromSkipsCheckpointAndMaterializedPrefix(t *testing.T) {
	oldKey := "frames/counter/3/1/00000000000000000001-00000000000000000002-old.json"
	newKey := "frames/counter/3/1/00000000000000000003-00000000000000000003-new.json"
	store := &recordingObjectStore{
		keys: map[string][]string{
			"frames/counter/3/": {oldKey, newKey},
		},
		objects: map[string][]byte{
			newKey: encodeFrameBatch(t, frameBatch{
				ObjectKind: "counter", ObjectID: 3, ObjectEpoch: 1, First: 3, Last: 3,
				Frames: []storage.ChangeBatch{changeBatch(3)},
			}),
		},
	}
	object := &Activation{objectStore: store, objectStoreBucket: "frames"}
	log, err := object.readGarageLogFrom(context.Background(), "counter", 3, &recoveredState{
		ObjectEpoch: 1,
		Sequence:    2,
		Values:      map[string][]byte{"value": {2}},
	})
	if err != nil {
		t.Fatalf("readGarageEpochFrom() error = %v", err)
	}
	state, _, err := materializeGarageLog(log, 1, 3, nil)
	if err != nil {
		t.Fatalf("materializeEpoch() error = %v", err)
	}
	if got := state.Values["value"]; len(got) != 1 || got[0] != 3 {
		t.Fatalf("materialized value = %v, want [3]", got)
	}
	if got := store.gets(); len(got) != 1 || got[0] != newKey {
		t.Fatalf("downloaded keys = %v, want [%s]", got, newKey)
	}
	if got := store.lists(); len(got) != 1 || got[0] != "frames/counter/3/" {
		t.Fatalf("listed prefixes = %v, want only frame prefix", got)
	}
	if log.checkpointBytes != 0 || log.frameBytes != len(store.objects[newKey]) {
		t.Fatalf("download bytes = checkpoint %d frame %d, want checkpoint 0 frame %d",
			log.checkpointBytes, log.frameBytes, len(store.objects[newKey]))
	}
}

func TestReadGarageLogDownloadsLatestCheckpointAcrossEpochs(t *testing.T) {
	oldKey := "checkpoints/counter/3/00000000000000000001-00000000000000000003-old.json"
	newKey := "checkpoints/counter/3/00000000000000000002-00000000000000000001-new.json"
	store := &recordingObjectStore{
		keys: map[string][]string{
			"checkpoints/counter/3/": {oldKey, newKey},
			"frames/counter/3/":      nil,
		},
		objects: map[string][]byte{
			oldKey: encodeCheckpoint(t, stateCheckpoint{
				ObjectKind: "counter", ObjectID: 3, ObjectEpoch: 1, Sequence: 1,
				Values: map[string][]byte{"value": {1}},
			}),
			newKey: encodeCheckpoint(t, stateCheckpoint{
				ObjectKind: "counter", ObjectID: 3, ObjectEpoch: 2, Sequence: 1,
				Values: map[string][]byte{"value": {4}},
			}),
		},
	}
	object := &Activation{objectStore: store, objectStoreBucket: "frames"}
	log, err := object.readGarageLog(context.Background(), "counter", 3)
	if err != nil {
		t.Fatalf("readGarageEpoch() error = %v", err)
	}
	if log.checkpoint.ObjectEpoch != 2 || log.checkpoint.Sequence != 1 || log.checkpoint.Values["value"][0] != 4 {
		t.Fatalf("checkpoint = epoch %d sequence %d value %v, want epoch 2 sequence 1 value [4]",
			log.checkpoint.ObjectEpoch, log.checkpoint.Sequence, log.checkpoint.Values["value"])
	}
	if got := store.gets(); len(got) != 1 || got[0] != newKey {
		t.Fatalf("downloaded keys = %v, want [%s]", got, newKey)
	}
	if log.checkpointBytes != len(store.objects[newKey]) || log.frameBytes != 0 {
		t.Fatalf("download bytes = checkpoint %d frame %d, want checkpoint %d frame 0",
			log.checkpointBytes, log.frameBytes, len(store.objects[newKey]))
	}
}

func TestLogicalStateBytesCountsKeysAndValues(t *testing.T) {
	values := map[string][]byte{
		"short":      []byte("value"),
		"longer-key": {1, 2, 3},
	}
	if got, want := logicalStateBytes(values), uint64(5+5+10+3); got != want {
		t.Fatalf("logicalStateBytes() = %d, want %d", got, want)
	}
}

func TestLatestCheckpointKeysIncludesLegacyEpochScopedCheckpoints(t *testing.T) {
	legacy := "checkpoints/counter/3/2/00000000000000000009-legacy.json"
	canonical := "checkpoints/counter/3/00000000000000000001-00000000000000000100-current.json"

	keys, err := latestCheckpointKeys([]string{canonical, legacy})
	if err != nil {
		t.Fatalf("latestCheckpointKeys() error = %v", err)
	}
	if len(keys) != 1 || keys[0] != legacy {
		t.Fatalf("latestCheckpointKeys() = %v, want legacy epoch-2 checkpoint", keys)
	}
}

func TestCheckpointWorkerCompactsGarageSuffix(t *testing.T) {
	checkpointKey := "checkpoints/counter/3/00000000000000000001-00000000000000000000-initial.json"
	frameKey := "frames/counter/3/1/00000000000000000001-00000000000000000002-frames.json"
	store := &recordingObjectStore{
		keys: map[string][]string{
			"checkpoints/counter/3/": {checkpointKey},
			"frames/counter/3/":      {frameKey},
		},
		objects: map[string][]byte{
			checkpointKey: encodeCheckpoint(t, stateCheckpoint{
				ObjectKind: "counter", ObjectID: 3, ObjectEpoch: 1, Sequence: 0,
				Values: map[string][]byte{},
			}),
			frameKey: encodeFrameBatch(t, frameBatch{
				ObjectKind: "counter", ObjectID: 3, ObjectEpoch: 1, First: 1, Last: 2,
				Frames: []storage.ChangeBatch{changeBatch(1), changeBatch(2)},
			}),
		},
	}
	cache := &testCheckpointStore{epoch: 1, values: map[string][]byte{}}
	object := &Activation{
		placement:         &nodev1.Placement{ObjectKind: "counter", ObjectId: 3, ObjectEpoch: 1},
		objectStore:       store,
		objectStoreBucket: "frames",
		checkpoints:       cache,
	}

	if err := object.compactGarageCheckpoint(context.Background(), 3); err != nil {
		t.Fatalf("compactGarageCheckpoint(below threshold) error = %v", err)
	}
	if got := store.puts(); len(got) != 0 {
		t.Fatalf("checkpoint uploads below threshold = %v, want none", got)
	}
	if err := object.compactGarageCheckpoint(context.Background(), 2); err != nil {
		t.Fatalf("compactGarageCheckpoint() error = %v", err)
	}
	puts := store.puts()
	if len(puts) != 1 || !strings.HasPrefix(puts[0],
		"checkpoints/counter/3/00000000000000000001-00000000000000000002-") {
		t.Fatalf("checkpoint uploads = %v, want one sequence-2 checkpoint", puts)
	}
	store.mu.Lock()
	encoded := append([]byte(nil), store.objects[puts[0]]...)
	store.mu.Unlock()
	var checkpoint stateCheckpoint
	if err := json.Unmarshal(encoded, &checkpoint); err != nil {
		t.Fatalf("decode uploaded checkpoint: %v", err)
	}
	if checkpoint.Sequence != 2 || checkpoint.Values["value"][0] != 2 {
		t.Fatalf("uploaded checkpoint = sequence %d value %v, want sequence 2 value [2]",
			checkpoint.Sequence, checkpoint.Values["value"])
	}
	epoch, sequence, values, ok := cache.Get("counter", 3)
	if !ok || epoch != 1 || sequence != 2 || values["value"][0] != 2 {
		t.Fatalf("cached checkpoint = (%d, %d, %v, %t), want epoch 1 sequence 2 value [2]", epoch, sequence, values, ok)
	}
}

func TestGetObjectsDownloadsConcurrently(t *testing.T) {
	store := &parallelObjectStore{
		started: make(chan struct{}, 4),
		release: make(chan struct{}),
	}
	object := &Activation{objectStore: store, objectStoreBucket: "frames"}
	type result struct {
		objects [][]byte
		err     error
	}
	done := make(chan result, 1)
	go func() {
		objects, err := object.getObjects(context.Background(), []string{"1", "2", "3", "4"})
		done <- result{objects: objects, err: err}
	}()
	for range 4 {
		select {
		case <-store.started:
		case <-time.After(time.Second):
			close(store.release)
			t.Fatal("object downloads did not start concurrently")
		}
	}
	close(store.release)
	got := <-done
	if got.err != nil {
		t.Fatalf("getObjects() error = %v", got.err)
	}
	if len(got.objects) != 4 || store.maximum.Load() < 2 {
		t.Fatalf("getObjects() downloaded %d objects with concurrency %d, want 4 objects concurrently",
			len(got.objects), store.maximum.Load())
	}
}

func TestPassiveRelocationReusesCachedBaselineAcrossSessions(t *testing.T) {
	newKey := "frames/counter/3/1/00000000000000000003-00000000000000000003-new.json"
	store := &recordingObjectStore{
		keys: map[string][]string{
			"frames/counter/3/": {newKey},
		},
		objects: map[string][]byte{
			newKey: encodeFrameBatch(t, frameBatch{
				ObjectKind: "counter", ObjectID: 3, ObjectEpoch: 1, First: 3, Last: 3,
				Frames: []storage.ChangeBatch{changeBatch(3)},
			}),
		},
	}
	cache := &testCheckpointStore{epoch: 1, sequence: 2, values: map[string][]byte{"value": {2}}}
	identity := &nodev1.PrecopyIdentity{
		SessionId: "retry", ObjectKind: "counter", ObjectId: 3,
		SourceRuntimeId: "source", SourceLeaseId: 1, SourceClusterId: "eu", SourceObjectEpoch: 1,
		TargetRuntimeId: "target", TargetLeaseId: 2, TargetClusterId: "us", TargetObjectEpoch: 2,
		GarageThrough: 3,
	}
	session, err := NewPassiveRelocationSession(context.Background(), identity, Dependencies{
		ObjectStore: store, ObjectStoreBucket: "frames", Checkpoints: cache,
	})
	if err != nil {
		t.Fatalf("NewPassiveRelocationSession() error = %v", err)
	}
	defer session.Close()
	generation, err := session.Attach(identity)
	if err != nil {
		t.Fatalf("Attach() error = %v", err)
	}
	if applied, err := session.PrepareBaseline(generation); err != nil || applied != 3 {
		t.Fatalf("PrepareBaseline() = (%d, %v), want (3, nil)", applied, err)
	}
	if cache.sequence != 3 || cache.values["value"][0] != 3 {
		t.Fatalf("cached baseline = sequence %d value %v, want sequence 3 value [3]",
			cache.sequence, cache.values["value"])
	}
	if got := store.lists(); len(got) != 1 || got[0] != "frames/counter/3/" {
		t.Fatalf("listed prefixes = %v, want no checkpoint listing", got)
	}
}

func TestPassiveRelocationDeduplicatesConcurrentBaselineLoads(t *testing.T) {
	store := &blockingListObjectStore{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	cache := &testCheckpointStore{epoch: 4, sequence: 2, values: map[string][]byte{"value": {2}}}
	loader := NewBaselineLoader()
	identities := []*nodev1.PrecopyIdentity{testPrecopyIdentity(), testPrecopyIdentity()}
	identities[1].SessionId = "retry"

	type result struct {
		applied uint64
		err     error
	}
	results := make(chan result, len(identities))
	for _, identity := range identities {
		session, err := NewPassiveRelocationSession(context.Background(), identity, Dependencies{
			ObjectStore: store, ObjectStoreBucket: "frames", Checkpoints: cache, Baselines: loader,
		})
		if err != nil {
			t.Fatalf("NewPassiveRelocationSession() error = %v", err)
		}
		defer session.Close()
		generation, err := session.Attach(identity)
		if err != nil {
			t.Fatalf("Attach() error = %v", err)
		}
		go func() {
			applied, err := session.PrepareBaseline(generation)
			results <- result{applied: applied, err: err}
		}()
	}

	select {
	case <-store.started:
	case <-time.After(time.Second):
		t.Fatal("baseline load did not start")
	}
	time.Sleep(20 * time.Millisecond)
	if got := store.listCount.Load(); got != 1 {
		t.Fatalf("concurrent baseline list calls = %d, want 1", got)
	}
	close(store.release)
	for range identities {
		result := <-results
		if result.err != nil || result.applied != 2 {
			t.Fatalf("PrepareBaseline() = (%d, %v), want (2, nil)", result.applied, result.err)
		}
	}
	if got := store.listCount.Load(); got != 1 {
		t.Fatalf("total baseline list calls = %d, want 1", got)
	}
}

func encodeFrameBatch(t *testing.T, batch frameBatch) []byte {
	t.Helper()
	encoded, err := json.Marshal(batch)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	return encoded
}

func encodeCheckpoint(t *testing.T, checkpoint stateCheckpoint) []byte {
	t.Helper()
	encoded, err := json.Marshal(checkpoint)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	return encoded
}

type recordingObjectStore struct {
	mu         sync.Mutex
	keys       map[string][]string
	objects    map[string][]byte
	putKeys    []string
	getKeys    []string
	listPrefix []string
}

func (s *recordingObjectStore) PutObject(
	_ context.Context,
	input *s3.PutObjectInput,
	_ ...func(*s3.Options),
) (*s3.PutObjectOutput, error) {
	encoded, err := io.ReadAll(input.Body)
	if err != nil {
		return nil, err
	}
	key := aws.ToString(input.Key)
	s.mu.Lock()
	if s.objects == nil {
		s.objects = make(map[string][]byte)
	}
	s.objects[key] = append([]byte(nil), encoded...)
	s.putKeys = append(s.putKeys, key)
	s.mu.Unlock()
	return &s3.PutObjectOutput{}, nil
}

func (s *recordingObjectStore) GetObject(
	_ context.Context,
	input *s3.GetObjectInput,
	_ ...func(*s3.Options),
) (*s3.GetObjectOutput, error) {
	key := aws.ToString(input.Key)
	s.mu.Lock()
	s.getKeys = append(s.getKeys, key)
	encoded := append([]byte(nil), s.objects[key]...)
	s.mu.Unlock()
	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(encoded))}, nil
}

func (s *recordingObjectStore) ListObjectsV2(
	_ context.Context,
	input *s3.ListObjectsV2Input,
	_ ...func(*s3.Options),
) (*s3.ListObjectsV2Output, error) {
	prefix := aws.ToString(input.Prefix)
	s.mu.Lock()
	s.listPrefix = append(s.listPrefix, prefix)
	keys := append([]string(nil), s.keys[prefix]...)
	s.mu.Unlock()
	objects := make([]s3types.Object, len(keys))
	for index, key := range keys {
		objects[index].Key = aws.String(key)
	}
	return &s3.ListObjectsV2Output{Contents: objects}, nil
}

func (s *recordingObjectStore) gets() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.getKeys...)
}

func (s *recordingObjectStore) puts() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.putKeys...)
}

func (s *recordingObjectStore) lists() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.listPrefix...)
}

type parallelObjectStore struct {
	started chan struct{}
	release chan struct{}
	active  atomic.Int64
	maximum atomic.Int64
}

func (*parallelObjectStore) PutObject(
	context.Context,
	*s3.PutObjectInput,
	...func(*s3.Options),
) (*s3.PutObjectOutput, error) {
	panic("unexpected PutObject")
}

func (s *parallelObjectStore) GetObject(
	ctx context.Context,
	input *s3.GetObjectInput,
	_ ...func(*s3.Options),
) (*s3.GetObjectOutput, error) {
	active := s.active.Add(1)
	defer s.active.Add(-1)
	for maximum := s.maximum.Load(); active > maximum && !s.maximum.CompareAndSwap(maximum, active); maximum = s.maximum.Load() {
	}
	s.started <- struct{}{}
	select {
	case <-s.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return &s3.GetObjectOutput{Body: io.NopCloser(strings.NewReader(aws.ToString(input.Key)))}, nil
}

func (*parallelObjectStore) ListObjectsV2(
	context.Context,
	*s3.ListObjectsV2Input,
	...func(*s3.Options),
) (*s3.ListObjectsV2Output, error) {
	panic("unexpected ListObjectsV2")
}

type testCheckpointStore struct {
	mu       sync.Mutex
	epoch    uint64
	sequence uint64
	values   map[string][]byte
}

func (s *testCheckpointStore) Get(_ string, _ uint64) (uint64, uint64, map[string][]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.epoch == 0 {
		return 0, 0, nil, false
	}
	return s.epoch, s.sequence, cloneValues(s.values), true
}

func (s *testCheckpointStore) Put(_ string, _, epoch, sequence uint64, values map[string][]byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.epoch = epoch
	s.sequence = sequence
	s.values = cloneValues(values)
}

type blockingListObjectStore struct {
	started   chan struct{}
	release   chan struct{}
	listCount atomic.Int64
	startOnce sync.Once
}

func (*blockingListObjectStore) PutObject(
	context.Context,
	*s3.PutObjectInput,
	...func(*s3.Options),
) (*s3.PutObjectOutput, error) {
	panic("unexpected PutObject")
}

func (*blockingListObjectStore) GetObject(
	context.Context,
	*s3.GetObjectInput,
	...func(*s3.Options),
) (*s3.GetObjectOutput, error) {
	panic("unexpected GetObject")
}

func (s *blockingListObjectStore) ListObjectsV2(
	ctx context.Context,
	_ *s3.ListObjectsV2Input,
	_ ...func(*s3.Options),
) (*s3.ListObjectsV2Output, error) {
	s.listCount.Add(1)
	s.startOnce.Do(func() { close(s.started) })
	select {
	case <-s.release:
		return &s3.ListObjectsV2Output{}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

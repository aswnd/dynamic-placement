package activation

import (
	"context"
	"slices"
	"testing"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/etcdmodel"
	"prototype/internal/object_sdk/storage"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestLocalPrecopyRecoveryStateUsesCompletePassivePrefix(t *testing.T) {
	identity := testPrecopyIdentity()
	placement := testPrecopyHandover(identity, 3).GetPlacement()
	source := etcdmodel.ObjectEpochRecord{
		RuntimeID:      identity.GetSourceRuntimeId(),
		RuntimeLeaseID: identity.GetSourceLeaseId(),
		ClusterID:      identity.GetSourceClusterId(),
		State:          etcdmodel.ObjectEpochStateDone,
		FinalSequence:  3,
	}
	session := &PassiveRelocationSession{
		identity: identity,
		prepared: true,
		applied:  3,
		values:   map[string][]byte{"value": []byte("three")},
	}
	object := &Activation{passiveRelocations: []*PassiveRelocationSession{session}}

	recovered, ok := object.localPrecopyRecoveryState(placement, source)
	if !ok || recovered.Sequence != 3 || string(recovered.Values["value"]) != "three" {
		t.Fatalf("localPrecopyRecoveryState() = %#v, %t, want sequence 3 value three", recovered, ok)
	}
	recovered.Values["value"][0] = 'X'
	if got := string(session.values["value"]); got != "three" {
		t.Fatalf("recovered state aliases passive session: got %q, want three", got)
	}
}

func TestLocalPrecopyRecoveryStateUsesIncompleteContiguousPrefix(t *testing.T) {
	identity := testPrecopyIdentity()
	placement := testPrecopyHandover(identity, 3).GetPlacement()
	source := etcdmodel.ObjectEpochRecord{
		RuntimeID:      identity.GetSourceRuntimeId(),
		RuntimeLeaseID: identity.GetSourceLeaseId(),
		ClusterID:      identity.GetSourceClusterId(),
		State:          etcdmodel.ObjectEpochStateDone,
		FinalSequence:  3,
	}
	incomplete := &PassiveRelocationSession{
		identity: identity,
		prepared: true,
		applied:  2,
		values:   map[string][]byte{"value": []byte("two")},
	}
	wrongIdentity := proto.Clone(identity).(*nodev1.PrecopyIdentity)
	wrongIdentity.SourceLeaseId++
	wrong := &PassiveRelocationSession{
		identity: wrongIdentity,
		prepared: true,
		applied:  3,
		values:   map[string][]byte{"value": []byte("three")},
	}
	object := &Activation{passiveRelocations: []*PassiveRelocationSession{wrong, incomplete}}

	recovered, ok := object.localPrecopyRecoveryState(placement, source)
	if !ok || recovered.Sequence != 2 || string(recovered.Values["value"]) != "two" {
		t.Fatalf("localPrecopyRecoveryState() = %#v, %t, want valid prefix through 2", recovered, ok)
	}
}

func TestLocalPrecopyRecoveryStateRejectsBadIdentity(t *testing.T) {
	identity := testPrecopyIdentity()
	placement := testPrecopyHandover(identity, 3).GetPlacement()
	source := etcdmodel.ObjectEpochRecord{
		RuntimeID: identity.GetSourceRuntimeId(), RuntimeLeaseID: identity.GetSourceLeaseId(),
		ClusterID: identity.GetSourceClusterId(), State: etcdmodel.ObjectEpochStateDone, FinalSequence: 3,
	}
	wrongIdentity := proto.Clone(identity).(*nodev1.PrecopyIdentity)
	wrongIdentity.SessionId = "unrelated-session"
	wrongIdentity.SourceLeaseId++
	object := &Activation{passiveRelocations: []*PassiveRelocationSession{{
		identity: wrongIdentity, prepared: true, applied: 2,
		values: map[string][]byte{"value": []byte("unrelated")},
	}}}

	if recovered, ok := object.localPrecopyRecoveryState(placement, source); ok {
		t.Fatalf("localPrecopyRecoveryState() accepted bad identity: %#v", recovered)
	}
}

func TestLocalPrecopyRecoveryStateUsesLateProof(t *testing.T) {
	identity := testPrecopyIdentity()
	handover := testPrecopyHandover(identity, 3)
	object := &Activation{startupDone: make(chan struct{})}
	object.OfferPreparedRelocation(&PreparedRelocation{
		Identity: identity,
		Proof:    handover.GetProof(),
		Values:   map[string][]byte{"value": []byte("three")},
	})
	source := etcdmodel.ObjectEpochRecord{
		RuntimeID:      identity.GetSourceRuntimeId(),
		RuntimeLeaseID: identity.GetSourceLeaseId(),
		ClusterID:      identity.GetSourceClusterId(),
		State:          etcdmodel.ObjectEpochStateDone,
		FinalSequence:  3,
	}

	recovered, ok := object.localPrecopyRecoveryState(handover.GetPlacement(), source)
	if !ok || string(recovered.Values["value"]) != "three" {
		t.Fatalf("localPrecopyRecoveryState() = %#v, %t, want three, true", recovered, ok)
	}
}

func TestRecoverDoneSourceEpochReplaysSuffixFromPassivePrefix(t *testing.T) {
	const frameKey = "frames/counter/9/4/00000000000000000002-00000000000000000004-test.json"
	store := &recordingObjectStore{
		keys: map[string][]string{"frames/counter/9/": {frameKey}},
		objects: map[string][]byte{frameKey: encodeFrameBatch(t, frameBatch{
			ObjectKind: "counter", ObjectID: 9, ObjectEpoch: 4, First: 2, Last: 4,
			Frames: []storage.ChangeBatch{
				{Sequence: 2, Changes: map[string]storage.Change{"prefix-only": {Kind: storage.PutChange, Value: []byte("garage-two")}}},
				{Sequence: 3, Changes: map[string]storage.Change{"value": {Kind: storage.PutChange, Value: []byte("three")}}},
				{Sequence: 4, Changes: map[string]storage.Change{"tail": {Kind: storage.PutChange, Value: []byte("four")}}},
			},
		})},
	}
	object := &Activation{objectStore: store, objectStoreBucket: "frames"}
	placement := &nodev1.Placement{ObjectKind: "counter", ObjectId: 9, RecoverySourceObjectEpoch: 4}
	prefix := &recoveredState{ObjectEpoch: 4, Sequence: 2,
		Values: map[string][]byte{"value": []byte("passive-two"), "prefix-only": []byte("retained")}}

	recovered, err := object.recoverDoneSourceEpochFrom(context.Background(), placement, 4, prefix)
	if err != nil {
		t.Fatalf("recoverDoneSourceEpochFrom() error = %v", err)
	}
	if string(recovered.Values["value"]) != "three" || string(recovered.Values["tail"]) != "four" ||
		string(recovered.Values["prefix-only"]) != "retained" {
		t.Fatalf("recovered values = %#v, want passive prefix plus suffix through four", recovered.Values)
	}
	for _, listed := range store.lists() {
		if listed == "checkpoints/counter/9/" {
			t.Fatal("partial-prefix recovery unexpectedly read a Garage checkpoint")
		}
	}
}

func TestRecoverDoneSourceEpochRejectsMissingSuffixFromPassivePrefix(t *testing.T) {
	store := &recordingObjectStore{keys: map[string][]string{"frames/counter/9/": nil}}
	object := &Activation{objectStore: store, objectStoreBucket: "frames"}
	placement := &nodev1.Placement{ObjectKind: "counter", ObjectId: 9, RecoverySourceObjectEpoch: 4}
	prefix := &recoveredState{ObjectEpoch: 4, Sequence: 2, Values: map[string][]byte{"value": []byte("two")}}

	_, err := object.recoverDoneSourceEpochFrom(context.Background(), placement, 3, prefix)
	if status.Code(err) != codes.DataLoss {
		t.Fatalf("recoverDoneSourceEpochFrom() code = %s, want %s", status.Code(err), codes.DataLoss)
	}
}

func TestRecoverDoneSourceEpochDownloadsOnlySeparateSuffixBatches(t *testing.T) {
	const oldKey = "frames/counter/9/4/00000000000000000001-00000000000000000002-old.json"
	const thirdKey = "frames/counter/9/4/00000000000000000003-00000000000000000003-third.json"
	const fourthKey = "frames/counter/9/4/00000000000000000004-00000000000000000004-fourth.json"
	store := &recordingObjectStore{
		keys: map[string][]string{"frames/counter/9/": {oldKey, thirdKey, fourthKey}},
		objects: map[string][]byte{
			thirdKey: encodeFrameBatch(t, frameBatch{
				ObjectKind: "counter", ObjectID: 9, ObjectEpoch: 4, First: 3, Last: 3,
				Frames: []storage.ChangeBatch{{Sequence: 3, Changes: map[string]storage.Change{
					"value": {Kind: storage.PutChange, Value: []byte("three")},
				}}},
			}),
			fourthKey: encodeFrameBatch(t, frameBatch{
				ObjectKind: "counter", ObjectID: 9, ObjectEpoch: 4, First: 4, Last: 4,
				Frames: []storage.ChangeBatch{{Sequence: 4, Changes: map[string]storage.Change{
					"tail": {Kind: storage.PutChange, Value: []byte("four")},
				}}},
			}),
		},
	}
	object := &Activation{objectStore: store, objectStoreBucket: "frames"}
	placement := &nodev1.Placement{ObjectKind: "counter", ObjectId: 9, RecoverySourceObjectEpoch: 4}
	prefix := &recoveredState{ObjectEpoch: 4, Sequence: 2,
		Values: map[string][]byte{"prefix-only": []byte("retained"), "value": []byte("two")}}

	recovered, err := object.recoverDoneSourceEpochFrom(context.Background(), placement, 4, prefix)
	if err != nil {
		t.Fatalf("recoverDoneSourceEpochFrom() error = %v", err)
	}
	if recovered.Sequence != 4 || string(recovered.Values["prefix-only"]) != "retained" ||
		string(recovered.Values["value"]) != "three" || string(recovered.Values["tail"]) != "four" {
		t.Fatalf("recovered = %#v, want passive prefix plus both suffix batches", recovered)
	}
	got := store.gets()
	if len(got) != 2 || !slices.Contains(got, thirdKey) || !slices.Contains(got, fourthKey) {
		t.Fatalf("downloaded keys = %v, want only %s and %s", got, thirdKey, fourthKey)
	}
	if got := store.lists(); len(got) != 1 || got[0] != "frames/counter/9/" {
		t.Fatalf("listed prefixes = %v, want only frame prefix", got)
	}
}

func TestRecoverDoneSourceEpochRejectsGapInsidePassiveSuffix(t *testing.T) {
	const fourthKey = "frames/counter/9/4/00000000000000000004-00000000000000000004-fourth.json"
	store := &recordingObjectStore{
		keys: map[string][]string{"frames/counter/9/": {fourthKey}},
		objects: map[string][]byte{fourthKey: encodeFrameBatch(t, frameBatch{
			ObjectKind: "counter", ObjectID: 9, ObjectEpoch: 4, First: 4, Last: 4,
			Frames: []storage.ChangeBatch{{Sequence: 4, Changes: map[string]storage.Change{
				"value": {Kind: storage.PutChange, Value: []byte("four")},
			}}},
		})},
	}
	object := &Activation{objectStore: store, objectStoreBucket: "frames"}
	placement := &nodev1.Placement{ObjectKind: "counter", ObjectId: 9, RecoverySourceObjectEpoch: 4}
	prefix := &recoveredState{ObjectEpoch: 4, Sequence: 2, Values: map[string][]byte{"value": []byte("two")}}

	_, err := object.recoverDoneSourceEpochFrom(context.Background(), placement, 4, prefix)
	if status.Code(err) != codes.DataLoss {
		t.Fatalf("recoverDoneSourceEpochFrom() code = %s, want %s for missing sequence 3", status.Code(err), codes.DataLoss)
	}
}

func TestRecoverDoneSourceEpochUsesCompleteGarageLog(t *testing.T) {
	const frameKey = "frames/counter/9/4/00000000000000000001-00000000000000000002-test.json"
	store := &recordingObjectStore{
		keys: map[string][]string{
			"checkpoints/counter/9/": nil,
			"frames/counter/9/":      {frameKey},
		},
		objects: map[string][]byte{
			frameKey: encodeFrameBatch(t, frameBatch{
				ObjectKind:  "counter",
				ObjectID:    9,
				ObjectEpoch: 4,
				First:       1,
				Last:        2,
				Frames: []storage.ChangeBatch{
					{Sequence: 1, Changes: map[string]storage.Change{
						"value": {Kind: storage.PutChange, Value: []byte("one")},
					}},
					{Sequence: 2, Changes: map[string]storage.Change{
						"value": {Kind: storage.PutChange, Value: []byte("two")},
					}},
				},
			}),
		},
	}
	object := &Activation{objectStore: store, objectStoreBucket: "frames"}
	placement := &nodev1.Placement{
		ObjectKind:                "counter",
		ObjectId:                  9,
		RecoverySourceObjectEpoch: 4,
		RecoverySourceClusterId:   "source",
	}

	recovered, err := object.recoverDoneSourceEpoch(context.Background(), placement, 2)
	if err != nil {
		t.Fatalf("recoverDoneSourceEpoch() error = %v", err)
	}
	if recovered.ObjectEpoch != 4 || recovered.Sequence != 2 || string(recovered.Values["value"]) != "two" {
		t.Fatalf("recovered state = epoch %d sequence %d value %q, want epoch 4 sequence 2 value two",
			recovered.ObjectEpoch, recovered.Sequence, recovered.Values["value"])
	}
}

func TestRecoverDoneSourceEpochRejectsGarageBeyondFinalSequence(t *testing.T) {
	const frameKey = "frames/counter/9/4/00000000000000000001-00000000000000000002-test.json"
	store := &recordingObjectStore{
		keys: map[string][]string{
			"checkpoints/counter/9/": nil,
			"frames/counter/9/":      {frameKey},
		},
		objects: map[string][]byte{
			frameKey: encodeFrameBatch(t, frameBatch{
				ObjectKind:  "counter",
				ObjectID:    9,
				ObjectEpoch: 4,
				First:       1,
				Last:        2,
				Frames: []storage.ChangeBatch{
					{Sequence: 1, Changes: map[string]storage.Change{"value": {Kind: storage.PutChange, Value: []byte("one")}}},
					{Sequence: 2, Changes: map[string]storage.Change{"value": {Kind: storage.PutChange, Value: []byte("two")}}},
				},
			}),
		},
	}
	object := &Activation{objectStore: store, objectStoreBucket: "frames"}
	placement := &nodev1.Placement{ObjectKind: "counter", ObjectId: 9, RecoverySourceObjectEpoch: 4}

	_, err := object.recoverDoneSourceEpoch(context.Background(), placement, 1)
	if status.Code(err) != codes.DataLoss {
		t.Fatalf("recoverDoneSourceEpoch() code = %s, want %s", status.Code(err), codes.DataLoss)
	}
}

func TestValidatePassiveLocalEpoch(t *testing.T) {
	generation := uint64(7)
	tests := []struct {
		name                 string
		sealed               bool
		lastSequence         int64
		authorizedGeneration *uint64
		wantError            bool
	}{
		{name: "empty"},
		{name: "sealed", sealed: true, wantError: true},
		{name: "has frames", lastSequence: 1, wantError: true},
		{name: "authorized", authorizedGeneration: &generation, wantError: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validatePassiveLocalEpoch(test.sealed, test.lastSequence, test.authorizedGeneration)
			if (err != nil) != test.wantError {
				t.Fatalf("validatePassiveLocalEpoch() error = %v, wantError %t", err, test.wantError)
			}
		})
	}
}

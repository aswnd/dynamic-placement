package relocationpolicy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"sort"
	"sync"
	"testing"
	"time"

	"prototype/internal/activationtypes"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestDecideRequiresDominantRemoteCluster(t *testing.T) {
	tests := []struct {
		name    string
		weights map[string]float64
		target  string
		move    bool
	}{
		{name: "dominant remote", weights: map[string]float64{"eu": 20, "us": 80}, target: "us", move: true},
		{name: "remote demand below old weight floor", weights: map[string]float64{"us": 40}, target: "us", move: true},
		{name: "cutover exceeds small improvement", weights: map[string]float64{"eu": 45, "us": 55}, move: false},
		{name: "local dominant", weights: map[string]float64{"eu": 80, "us": 20}, move: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			target, move := Decide("eu", test.weights)
			if target != test.target || move != test.move {
				t.Fatalf("Decide() = (%q, %t), want (%q, %t)", target, move, test.target, test.move)
			}
		})
	}
}

func TestEvaluatePricesDestinationDowntimeAndPreparation(t *testing.T) {
	weights := map[string]float64{"eu": 20, "us": 80}
	decision := Evaluate("eu", []string{"eu", "us"}, weights, PricingDemandWeighted)
	if !decision.Move || decision.CandidateClusterID != "us" {
		t.Fatalf("Evaluate() = %+v, want relocation to us", decision)
	}
	scale := math.Ln2 / distributionHalfLife.Seconds()
	before := distanceWeightedCost("eu", weights) * scale * forecastHorizon.Seconds()
	after := distanceWeightedCost("us", weights) * scale * forecastHorizon.Seconds()
	after += (distanceWeightedCost("eu", weights) - distanceWeightedCost("us", weights)) * scale * (relocationTotal - relocationDowntime).Seconds()
	after += movementCost(PricingDemandWeighted, ForecastSample{Rates: map[string]float64{"eu": 20 * scale, "us": 80 * scale}}, relocationDowntime)
	if math.Abs(decision.CurrentCost-before) > 1e-6 || math.Abs(decision.PredictedCost-after) > 1e-6 {
		t.Fatalf("costs = (%v,%v), want (%v,%v)", decision.CurrentCost, decision.PredictedCost, before, after)
	}
}

func TestReactiveFreeCanMoveWhenAwareStays(t *testing.T) {
	weights := map[string]float64{"eu": 45, "us": 55}
	free := Evaluate("eu", []string{"eu", "us"}, weights, PricingFree)
	aware := Evaluate("eu", []string{"eu", "us"}, weights, PricingDemandWeighted)
	if !free.Move || free.CandidateClusterID != "us" || aware.Move {
		t.Fatalf("free = %+v, aware = %+v", free, aware)
	}
}

func TestProactiveMoveMustStartBeforeNextTickAndAfterEvaluation(t *testing.T) {
	tick := time.Unix(100, 0)
	requestedAt := tick.Add(2 * time.Second)
	now := tick.Add(4 * time.Second)
	tests := []struct {
		name      string
		moveAfter time.Duration
		wantMove  bool
	}{
		{name: "before next tick", moveAfter: 7 * time.Second, wantMove: true},
		{name: "at next tick", moveAfter: 8 * time.Second},
		{name: "after next tick", moveAfter: 10 * time.Second},
		{name: "already past", moveAfter: time.Second},
		{name: "at evaluation", moveAfter: 2 * time.Second},
		{name: "immediate", moveAfter: 0, wantMove: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			decision := ProactiveDecision{Move: true, MoveAfter: test.moveAfter, Reason: "forecast_path_moves_now"}
			moveAt := proactiveMoveAt(&decision, requestedAt, tick.Add(evaluationInterval), now)
			if decision.Move != test.wantMove {
				t.Fatalf("decision = %+v, want move %t", decision, test.wantMove)
			}
			if test.wantMove {
				wantAt := time.Time{}
				if test.moveAfter > 0 {
					wantAt = requestedAt.Add(test.moveAfter)
				}
				if !moveAt.Equal(wantAt) {
					t.Fatalf("moveAt = %s, want %s", moveAt, wantAt)
				}
			} else if !moveAt.IsZero() || decision.Reason != "forecast_path_defers_move" {
				t.Fatalf("deferred decision = %+v, moveAt = %s", decision, moveAt)
			}
		})
	}
}

func TestEvaluateStaysWhenDistanceIsUnavailable(t *testing.T) {
	decision := Evaluate("eu", []string{"eu", "us"}, map[string]float64{"unknown": 100}, PricingDemandWeighted)
	if decision.Move || decision.Reason != "distance_unavailable" {
		t.Fatalf("Evaluate() = %+v, want safe stay for missing distance", decision)
	}
}

func TestPolicyReactsWithinScenarioDemandPhases(t *testing.T) {
	tests := []struct {
		name         string
		initialRates map[string]float64
		shiftedRates map[string]float64
		warmup       time.Duration
		deadline     time.Duration
	}{
		{
			name:         "abrupt region shift",
			initialRates: map[string]float64{"eu": 60},
			shiftedRates: map[string]float64{"us": 60},
			warmup:       3 * time.Minute,
			deadline:     90 * time.Second,
		},
		{
			name:         "oscillating demand phase",
			initialRates: map[string]float64{"eu": 50, "us": 10},
			shiftedRates: map[string]float64{"eu": 10, "us": 50},
			warmup:       2 * time.Minute,
			deadline:     100 * time.Second,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			weights := make(map[string]float64)
			for elapsed := time.Duration(0); elapsed < test.warmup; elapsed += evaluationInterval {
				advancePolicyWeights(weights, test.initialRates, evaluationInterval)
				if decision := Evaluate("eu", []string{"eu", "us"}, weights, PricingDemandWeighted); decision.Move {
					t.Fatalf("policy moved during the initial local phase: %+v", decision)
				}
			}

			for elapsed := evaluationInterval; elapsed <= test.deadline; elapsed += evaluationInterval {
				advancePolicyWeights(weights, test.shiftedRates, evaluationInterval)
				if decision := Evaluate("eu", []string{"eu", "us"}, weights, PricingDemandWeighted); decision.Move {
					if decision.CandidateClusterID != "us" {
						t.Fatalf("policy selected %q, want us", decision.CandidateClusterID)
					}
					return
				}
			}
			t.Fatalf("policy did not react within %s", test.deadline)
		})
	}
}

func advancePolicyWeights(weights, rates map[string]float64, elapsed time.Duration) {
	factor := math.Exp2(-float64(elapsed) / float64(distributionHalfLife))
	for clusterID, weight := range weights {
		weights[clusterID] = weight * factor
	}
	for clusterID, rate := range rates {
		weights[clusterID] += rate * elapsed.Seconds()
	}
}

func TestObservationForLocalSuccessorKeepsDistribution(t *testing.T) {
	key := activationtypes.Key{Kind: "counter", ID: 42}
	distributions := map[activationtypes.Key]*distribution{
		key: {
			epoch: 2, revision: 8, updatedAt: time.Now(), loaded: true,
			weights: map[string]float64{"us": 8}, persistedRevision: 8,
		},
	}
	manager := &Manager{}
	manager.observe(context.Background(), distributions, Observation{
		Key: key, ObjectEpoch: 3, OriginClusterID: "eu",
	})

	got := distributions[key]
	if got.epoch != 3 || got.revision != 9 || got.weights["us"] < 7.99 || got.weights["eu"] != 1 {
		t.Fatalf("successor distribution = epoch %d revision %d weights %v", got.epoch, got.revision, got.weights)
	}
}

func TestEpochAdvanceWhileLoadingRestartsSnapshotLoad(t *testing.T) {
	objects := &memoryObjectStore{
		objects:          make(map[string][]byte),
		firstListStarted: make(chan struct{}),
		releaseFirstList: make(chan struct{}),
	}
	manager := New("eu", NewStore(objects, "bucket"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager.Start(ctx)
	key := activationtypes.Key{Kind: "counter", ID: 42}

	manager.Record(ctx, Observation{Key: key, ObjectEpoch: 2, OriginClusterID: "us"})
	select {
	case <-objects.firstListStarted:
	case <-time.After(time.Second):
		t.Fatal("initial snapshot load did not start")
	}
	manager.Record(ctx, Observation{Key: key, ObjectEpoch: 3, OriginClusterID: "us"})
	close(objects.releaseFirstList)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		current, ok := manager.currentSnapshots(ctx)
		if !ok {
			t.Fatal("manager stopped while loading the successor epoch")
		}
		if len(current) == 1 && current[0].ObjectEpoch == 3 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("successor epoch remained unloaded after the stale load completed")
}

func TestDistributionUploadStopsAfterRelease(t *testing.T) {
	objects := &memoryObjectStore{objects: make(map[string][]byte)}
	manager := New("eu", NewStore(objects, "bucket"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager.Start(ctx)
	key := activationtypes.Key{Kind: "counter", ID: 42}

	manager.Record(ctx, Observation{Key: key, ObjectEpoch: 2, OriginClusterID: "us"})
	deadline := time.Now().Add(time.Second)
	for {
		current, ok := manager.currentSnapshots(ctx)
		if !ok {
			t.Fatal("manager stopped while loading the distribution")
		}
		if len(current) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("distribution did not finish loading")
		}
		time.Sleep(time.Millisecond)
	}
	if !manager.uploadDistributions(ctx) {
		t.Fatal("distribution uploader stopped unexpectedly")
	}
	objects.mu.Lock()
	uploadsBeforeRelease := len(objects.objects)
	objects.mu.Unlock()
	if uploadsBeforeRelease != 1 {
		t.Fatalf("uploads before release = %d, want 1", uploadsBeforeRelease)
	}

	manager.Record(ctx, Observation{Key: key, ObjectEpoch: 2, OriginClusterID: "eu"})
	manager.Release(ctx, key, 2)
	current, ok := manager.currentSnapshots(ctx)
	if !ok {
		t.Fatal("manager stopped after release")
	}
	if len(current) != 0 {
		t.Fatalf("snapshots after release = %d, want 0", len(current))
	}
	if !manager.uploadDistributions(ctx) {
		t.Fatal("distribution uploader stopped unexpectedly")
	}
	objects.mu.Lock()
	uploadsAfterRelease := len(objects.objects)
	objects.mu.Unlock()
	if uploadsAfterRelease != uploadsBeforeRelease {
		t.Fatalf("uploads after release = %d, want %d", uploadsAfterRelease, uploadsBeforeRelease)
	}
}

func TestReleaseCancelsDistributionUploadInFlight(t *testing.T) {
	objects := &memoryObjectStore{
		objects:    make(map[string][]byte),
		putStarted: make(chan struct{}),
	}
	manager := New("eu", NewStore(objects, "bucket"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager.Start(ctx)
	key := activationtypes.Key{Kind: "counter", ID: 42}

	manager.Record(ctx, Observation{Key: key, ObjectEpoch: 2, OriginClusterID: "us"})
	deadline := time.Now().Add(time.Second)
	for {
		current, ok := manager.currentSnapshots(ctx)
		if !ok {
			t.Fatal("manager stopped while loading the distribution")
		}
		if len(current) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("distribution did not finish loading")
		}
		time.Sleep(time.Millisecond)
	}

	uploadDone := make(chan bool, 1)
	go func() { uploadDone <- manager.uploadDistributions(ctx) }()
	select {
	case <-objects.putStarted:
	case <-time.After(time.Second):
		t.Fatal("distribution upload did not start")
	}
	manager.Release(ctx, key, 2)
	if current, ok := manager.currentSnapshots(ctx); !ok || len(current) != 0 {
		t.Fatalf("snapshots after release = %d, manager running = %t", len(current), ok)
	}
	select {
	case running := <-uploadDone:
		if !running {
			t.Fatal("distribution uploader stopped after object release")
		}
	case <-time.After(time.Second):
		t.Fatal("in-flight distribution upload was not canceled")
	}
	objects.mu.Lock()
	uploads := len(objects.objects)
	objects.mu.Unlock()
	if uploads != 0 {
		t.Fatalf("completed uploads after release = %d, want 0", uploads)
	}
}

func TestRecordDropsObservationWhenCommandBufferIsFull(t *testing.T) {
	manager := New("eu", nil)
	for range cap(manager.commands) {
		manager.commands <- struct{}{}
	}
	done := make(chan struct{})
	go func() {
		manager.Record(context.Background(), Observation{
			Key: activationtypes.Key{Kind: "counter", ID: 42}, ObjectEpoch: 2, OriginClusterID: "us",
		})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Record() blocked on a full policy command buffer")
	}
	if got := manager.droppedFull.Load(); got != 1 {
		t.Fatalf("buffer-full drops = %d, want 1", got)
	}
}

func TestDroppedObservationsAreReportedByReason(t *testing.T) {
	var output bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	manager := New("eu", nil)
	manager.Record(context.Background(), Observation{})
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	manager.Record(canceled, Observation{
		Key: activationtypes.Key{Kind: "counter", ID: 42}, ObjectEpoch: 2, OriginClusterID: "us",
	})
	manager.reportDroppedObservations()

	var record map[string]any
	if err := json.NewDecoder(&output).Decode(&record); err != nil {
		t.Fatal(err)
	}
	if record["event"] != "policy_observations_dropped" || record["count"] != float64(2) ||
		record["invalid_count"] != float64(1) || record["context_closed_count"] != float64(1) {
		t.Fatalf("unexpected drop record: %#v", record)
	}
}

func TestStorePutReportsObjectStoreFailureAsUnavailable(t *testing.T) {
	store := NewStore(&memoryObjectStore{putErr: errors.New("garage unavailable")}, "bucket")
	err := store.Put(context.Background(), Snapshot{
		Version: 1, ObjectKind: "counter", ObjectID: 42, ObjectEpoch: 2, Revision: 1,
		UpdatedAt: time.Now(), Weights: map[string]float64{"us": 1},
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("Put() code = %s, want %s", status.Code(err), codes.Unavailable)
	}
}

func TestStoreLatestUsesNewestSnapshotNotAfterRequestedEpoch(t *testing.T) {
	objects := &memoryObjectStore{objects: make(map[string][]byte)}
	store := NewStore(objects, "bucket")
	key := activationtypes.Key{Kind: "counter", ID: 42}
	for _, snapshot := range []Snapshot{
		{Version: 1, ObjectKind: key.Kind, ObjectID: key.ID, ObjectEpoch: 2, Revision: 7,
			UpdatedAt: time.Unix(1, 0), Weights: map[string]float64{"eu": 7}},
		{Version: 1, ObjectKind: key.Kind, ObjectID: key.ID, ObjectEpoch: 3, Revision: 9,
			UpdatedAt: time.Unix(2, 0), Weights: map[string]float64{"us": 9}},
	} {
		if err := store.Put(context.Background(), snapshot); err != nil {
			t.Fatalf("Put() error = %v", err)
		}
	}

	latest, found, err := store.Latest(context.Background(), key, 2)
	if err != nil || !found {
		t.Fatalf("Latest() = (%+v, %t, %v), want epoch 2 snapshot", latest, found, err)
	}
	if latest.ObjectEpoch != 2 || latest.Revision != 7 || latest.Weights["eu"] != 7 {
		t.Fatalf("Latest() = %+v, want epoch 2 revision 7", latest)
	}
}

type memoryObjectStore struct {
	mu               sync.Mutex
	objects          map[string][]byte
	putErr           error
	putStarted       chan struct{}
	firstListSeen    bool
	firstListStarted chan struct{}
	releaseFirstList chan struct{}
}

func (s *memoryObjectStore) PutObject(
	ctx context.Context,
	input *s3.PutObjectInput,
	_ ...func(*s3.Options),
) (*s3.PutObjectOutput, error) {
	if s.putErr != nil {
		return nil, s.putErr
	}
	if s.putStarted != nil {
		close(s.putStarted)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	encoded, err := io.ReadAll(input.Body)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.objects[aws.ToString(input.Key)] = encoded
	s.mu.Unlock()
	return &s3.PutObjectOutput{}, nil
}

func (s *memoryObjectStore) GetObject(
	_ context.Context,
	input *s3.GetObjectInput,
	_ ...func(*s3.Options),
) (*s3.GetObjectOutput, error) {
	s.mu.Lock()
	encoded := append([]byte(nil), s.objects[aws.ToString(input.Key)]...)
	s.mu.Unlock()
	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(encoded))}, nil
}

func (s *memoryObjectStore) ListObjectsV2(
	_ context.Context,
	input *s3.ListObjectsV2Input,
	_ ...func(*s3.Options),
) (*s3.ListObjectsV2Output, error) {
	s.mu.Lock()
	block := s.firstListStarted != nil && !s.firstListSeen
	if block {
		s.firstListSeen = true
	}
	s.mu.Unlock()
	if block {
		close(s.firstListStarted)
		<-s.releaseFirstList
	}
	s.mu.Lock()
	keys := make([]string, 0, len(s.objects))
	for key := range s.objects {
		keys = append(keys, key)
	}
	s.mu.Unlock()
	sort.Strings(keys)
	contents := make([]types.Object, 0, len(keys))
	for _, key := range keys {
		contents = append(contents, types.Object{Key: aws.String(key)})
	}
	return &s3.ListObjectsV2Output{Contents: contents}, nil
}

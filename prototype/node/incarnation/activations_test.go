package incarnation

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/activationtypes"
	"prototype/node/incarnation/activation"
	"prototype/node/incarnation/relocationpolicy"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestPlacementsMatchOwnershipIgnoresRemainingLeaseTTL(t *testing.T) {
	admitted := &nodev1.Placement{
		RuntimeId: "RT-EU-1", ObjectEpoch: 2, LeaseId: 42, ClusterId: "eu",
		RuntimeAddress: "dns:///node-eu-1:9090", RecoverySourceObjectEpoch: 1,
		RecoverySourceClusterId: "us", ObjectKind: "counter", ObjectId: 7,
		LeaseTtlSeconds: 14,
	}
	forwarded := proto.Clone(admitted).(*nodev1.Placement)
	forwarded.LeaseTtlSeconds = 9

	if !placementsMatchOwnership(admitted, forwarded) {
		t.Fatal("same ownership with a lower remaining lease TTL did not match")
	}
}

func TestPlacementsMatchOwnershipRejectsDifferentLease(t *testing.T) {
	admitted := &nodev1.Placement{
		RuntimeId: "RT-EU-1", ObjectEpoch: 2, LeaseId: 42, ClusterId: "eu",
		RuntimeAddress: "dns:///node-eu-1:9090", RecoverySourceObjectEpoch: 1,
		RecoverySourceClusterId: "us", ObjectKind: "counter", ObjectId: 7,
		LeaseTtlSeconds: 14,
	}
	forwarded := proto.Clone(admitted).(*nodev1.Placement)
	forwarded.LeaseId = 43

	if placementsMatchOwnership(admitted, forwarded) {
		t.Fatal("different incarnation leases matched")
	}
}

func TestTransientStartupFailureIsSafeToRetry(t *testing.T) {
	for _, code := range []codes.Code{codes.Canceled, codes.DeadlineExceeded, codes.Unavailable} {
		t.Run(code.String(), func(t *testing.T) {
			err := invocationStartupError(status.Error(code, "startup failed"))
			if status.Code(err) != codes.Aborted {
				t.Fatalf("invocationStartupError() code = %s, want %s", status.Code(err), codes.Aborted)
			}
		})
	}
}

func TestTerminalRelocationRecoveryError(t *testing.T) {
	for _, code := range []codes.Code{codes.Canceled, codes.DeadlineExceeded, codes.Unavailable} {
		t.Run(code.String(), func(t *testing.T) {
			if terminalRelocationRecoveryError(status.Error(code, "recovery failed")) {
				t.Fatalf("terminalRelocationRecoveryError(%s) = true, want false", code)
			}
		})
	}

	for _, code := range []codes.Code{codes.Aborted, codes.FailedPrecondition, codes.DataLoss, codes.Internal, codes.Unknown} {
		t.Run(code.String(), func(t *testing.T) {
			if !terminalRelocationRecoveryError(status.Error(code, "recovery failed")) {
				t.Fatalf("terminalRelocationRecoveryError(%s) = false, want true", code)
			}
		})
	}
}

func TestDrainingObjectRejectsStalePlacementWithoutReactivation(t *testing.T) {
	placement := &nodev1.Placement{
		RuntimeId: "RT-EU-1", ObjectEpoch: 2, LeaseId: 42, ClusterId: "eu",
		RuntimeAddress: "dns:///node-eu-1:9090", ObjectKind: "counter", ObjectId: 7,
	}
	runtime := New("RT-EU-1", "dns:///node-eu-1:9090", "eu", nil, Dependencies{}, nil)
	runtime.activations[activationtypes.Key{Kind: "counter", ID: 7}] = &objectState{
		placement: placement,
		draining:  true,
	}

	_, err := runtime.getOrCreateActivation(context.Background(), placement)
	if status.Code(err) != codes.Aborted {
		t.Fatalf("getOrCreateActivation() code = %s, want %s", status.Code(err), codes.Aborted)
	}
}

func TestRelocationReservationLeavesAdmissionOpenUntilDrainStarts(t *testing.T) {
	placement := &nodev1.Placement{
		RuntimeId: "RT-EU-1", ObjectEpoch: 2, LeaseId: 42, ClusterId: "eu",
		RuntimeAddress: "dns:///node-eu-1:9090", ObjectKind: "counter", ObjectId: 7,
	}
	key := activationtypes.Key{Kind: "counter", ID: 7}
	object := activation.New(activation.Config{
		Key:          key,
		Placement:    placement,
		FenceContext: context.Background(),
	})
	runtime := New("RT-EU-1", "dns:///node-eu-1:9090", "eu", nil, Dependencies{}, nil)
	runtime.activations[key] = &objectState{
		placement:   placement,
		activation:  object,
		fenceBefore: placement.GetObjectEpoch(),
		relocating:  true,
	}

	got, err := runtime.getOrCreateActivation(context.Background(), placement)
	if err != nil || got != object {
		t.Fatalf("reserved getOrCreateActivation() = (%p, %v), want (%p, nil)", got, err, object)
	}
	if err := runtime.startRelocationDrain(placement, object); err != nil {
		t.Fatalf("startRelocationDrain() error = %v", err)
	}
	if err := object.Enqueue(activationtypes.Request{Context: context.Background()}); status.Code(err) != codes.Aborted {
		t.Fatalf("Enqueue() after drain code = %s, want %s", status.Code(err), codes.Aborted)
	}
	state := runtime.activations[key]
	if !state.draining || state.fenceBefore != 3 {
		t.Fatalf("drain state = (draining %t, fenceBefore %d), want (true, 3)",
			state.draining, state.fenceBefore)
	}
}

func TestCancelRelocationReleasesOnlyPreDrainReservation(t *testing.T) {
	placement := &nodev1.Placement{
		RuntimeId: "RT-EU-1", ObjectEpoch: 2, LeaseId: 42, ClusterId: "eu",
		RuntimeAddress: "dns:///node-eu-1:9090", ObjectKind: "counter", ObjectId: 7,
	}
	key := activationtypes.Key{Kind: "counter", ID: 7}
	runtime := New("RT-EU-1", "dns:///node-eu-1:9090", "eu", nil, Dependencies{}, nil)
	state := &objectState{placement: placement, relocating: true}
	runtime.activations[key] = state

	runtime.cancelRelocation(placement)
	if state.relocating {
		t.Fatal("pre-drain relocation reservation was not released")
	}

	state.relocating = true
	state.draining = true
	runtime.cancelRelocation(placement)
	if !state.relocating {
		t.Fatal("draining relocation reservation was incorrectly released")
	}
}

func TestFinishRelocationRetiresPlacementAndPreservesEpochFence(t *testing.T) {
	source := &nodev1.Placement{
		RuntimeId: "RT-EU-1", ObjectEpoch: 2, LeaseId: 42, ClusterId: "eu",
		RuntimeAddress: "dns:///node-eu-1:9090", ObjectKind: "counter", ObjectId: 7,
	}
	key := activationtypes.Key{Kind: "counter", ID: 7}
	runtime := New("RT-EU-1", "dns:///node-eu-1:9090", "eu", nil, Dependencies{}, nil)
	runtime.activations[key] = &objectState{
		placement:   source,
		fenceBefore: source.GetObjectEpoch() + 1,
		relocating:  true,
		draining:    true,
	}

	runtime.finishRelocation(source)

	state := runtime.activations[key]
	if state.draining {
		t.Fatal("relocated object remained draining")
	}
	if state.relocating {
		t.Fatal("relocation reservation was not cleared")
	}
	if state.placement != nil {
		t.Fatal("source placement was not retired")
	}
	if state.fenceBefore != 3 {
		t.Fatalf("fenceBefore = %d, want 3", state.fenceBefore)
	}
	_, err := runtime.getOrCreateActivation(context.Background(), source)
	if status.Code(err) != codes.Aborted {
		t.Fatalf("stale source getOrCreateActivation() code = %s, want %s", status.Code(err), codes.Aborted)
	}
	future := proto.Clone(source).(*nodev1.Placement)
	future.ObjectEpoch++
	_, err = runtime.getOrCreateActivation(context.Background(), future)
	if status.Code(err) != codes.NotFound {
		t.Fatalf("future getOrCreateActivation() code = %s, want %s", status.Code(err), codes.NotFound)
	}
}

func TestLocalRelocationSuccessorAdvancesEpochOnSameIncarnation(t *testing.T) {
	source := &nodev1.Placement{
		RuntimeId: "RT-EU-1", ObjectEpoch: 2, LeaseId: 42, ClusterId: "eu",
		RuntimeAddress: "dns:///node-eu-1:9090", RecoverySourceObjectEpoch: 1,
		RecoverySourceClusterId: "us", ObjectKind: "counter", ObjectId: 7,
		LeaseTtlSeconds: 9,
	}
	runtime := New("RT-EU-1", "dns:///node-eu-1:9090", "eu", nil, Dependencies{}, nil)

	target := runtime.localRelocationSuccessor(source)

	if target.GetRuntimeId() != source.GetRuntimeId() ||
		target.GetLeaseId() != source.GetLeaseId() ||
		target.GetClusterId() != source.GetClusterId() ||
		target.GetRuntimeAddress() != source.GetRuntimeAddress() {
		t.Fatalf("successor changed runtime incarnation: %+v", target)
	}
	if target.GetObjectEpoch() != source.GetObjectEpoch()+1 ||
		target.GetRecoverySourceObjectEpoch() != source.GetObjectEpoch() ||
		target.GetRecoverySourceClusterId() != source.GetClusterId() {
		t.Fatalf("successor has invalid epoch lineage: %+v", target)
	}
	if target.GetObjectKind() != source.GetObjectKind() || target.GetObjectId() != source.GetObjectId() {
		t.Fatalf("successor changed object identity: %+v", target)
	}
	if target.GetLeaseTtlSeconds() != 0 {
		t.Fatalf("successor copied advisory lease TTL: %+v", target)
	}
}

func TestPolicyRelocationPlacementUsesIncarnationRelocationState(t *testing.T) {
	placement := &nodev1.Placement{
		RuntimeId: "RT-EU-1", ObjectEpoch: 2, LeaseId: 42, ClusterId: "eu",
		RuntimeAddress: "dns:///node-eu-1:9090", ObjectKind: "counter", ObjectId: 7,
	}
	key := activationtypes.Key{Kind: "counter", ID: 7}
	object := activation.New(activation.Config{Placement: placement, FenceContext: context.Background()})
	runtime := New("RT-EU-1", "dns:///node-eu-1:9090", "eu", nil, Dependencies{}, nil)
	state := &objectState{placement: placement, activation: object}
	runtime.activations[key] = state
	recommendation := relocationpolicy.Recommendation{Key: key, ObjectEpoch: 2, TargetClusterID: "us"}

	got, reason := runtime.policyRelocationPlacement(recommendation)
	if got == nil || got == placement || !placementsMatchOwnership(got, placement) || reason != "recommendation_accepted" {
		t.Fatalf("policyRelocationPlacement() = (%v, %q), want cloned current placement", got, reason)
	}
	state.relocating = true
	if got, reason := runtime.policyRelocationPlacement(recommendation); got != nil || reason != "already_relocating" {
		t.Fatalf("policyRelocationPlacement() during relocation = (%v, %q), want already_relocating", got, reason)
	}
}

func TestScheduledPolicyRecommendationWaitsAndRechecksPlacement(t *testing.T) {
	var output bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runtime := &Incarnation{fenceCtx: ctx, activations: make(map[activationtypes.Key]*objectState)}
	deadline := time.Now().Add(40 * time.Millisecond)
	runtime.executeScheduledPolicyRecommendation(relocationpolicy.Recommendation{
		Key: activationtypes.Key{Kind: "counter", ID: 7}, ObjectEpoch: 2,
		TargetClusterID: "us", Policy: relocationpolicy.ModeProactive, MoveAt: deadline,
	})
	if time.Now().Before(deadline) || !bytes.Contains(output.Bytes(), []byte(`"reason":"activation_unavailable"`)) {
		t.Fatalf("scheduled recommendation executed too early or did not recheck placement: %s", output.String())
	}

	output.Reset()
	cancel()
	runtime.executeScheduledPolicyRecommendation(relocationpolicy.Recommendation{
		MoveAt: time.Now().Add(time.Second),
	})
	if output.Len() != 0 {
		t.Fatalf("fenced runtime executed a scheduled recommendation: %s", output.String())
	}
}

func TestExpiredScheduledPolicyRecommendationIsSkipped(t *testing.T) {
	var output bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	runtime := &Incarnation{fenceCtx: context.Background()}
	runtime.executeScheduledPolicyRecommendation(relocationpolicy.Recommendation{
		Key: activationtypes.Key{Kind: "counter", ID: 7}, ObjectEpoch: 2,
		RecommendationID: "expired", TargetClusterID: "us",
		Policy: relocationpolicy.ModeProactive, MoveAt: time.Now().Add(-time.Second),
	})
	if !bytes.Contains(output.Bytes(), []byte(`"reason":"scheduled_start_elapsed"`)) ||
		!bytes.Contains(output.Bytes(), []byte(`"decision":"skip"`)) ||
		bytes.Contains(output.Bytes(), []byte(`"decision":"execute"`)) {
		t.Fatalf("expired recommendation was not skipped: %s", output.String())
	}
}

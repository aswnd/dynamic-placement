package activation

import (
	"testing"

	nodev1 "prototype/api/node/v1"
)

func TestCompletedHandoverMatchesPlacement(t *testing.T) {
	placement := &nodev1.Placement{
		RuntimeId:                 "target",
		LeaseId:                   22,
		ObjectEpoch:               5,
		RecoverySourceObjectEpoch: 4,
	}
	handover := &nodev1.CompletedHandover{
		SourceObjectEpoch: 4,
		TargetObjectEpoch: 5,
		TargetRuntimeId:   "target",
		TargetLeaseId:     22,
	}
	if !completedHandoverMatchesPlacement(handover, placement) {
		t.Fatal("matching completed handover was rejected")
	}

	tests := []struct {
		name   string
		mutate func(*nodev1.CompletedHandover)
	}{
		{name: "source epoch", mutate: func(value *nodev1.CompletedHandover) { value.SourceObjectEpoch++ }},
		{name: "target epoch", mutate: func(value *nodev1.CompletedHandover) { value.TargetObjectEpoch++ }},
		{name: "target runtime", mutate: func(value *nodev1.CompletedHandover) { value.TargetRuntimeId = "other" }},
		{name: "target lease", mutate: func(value *nodev1.CompletedHandover) { value.TargetLeaseId++ }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			changed := *handover
			test.mutate(&changed)
			if completedHandoverMatchesPlacement(&changed, placement) {
				t.Fatal("mismatched completed handover was accepted")
			}
		})
	}
}

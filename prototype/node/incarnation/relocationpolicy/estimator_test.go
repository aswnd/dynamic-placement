package relocationpolicy

import (
	"testing"
	"time"
)

func TestFixedRelocationEstimate(t *testing.T) {
	estimate := fixedRelocationEstimate()
	if !estimate.Feasible || estimate.Total != 7_206_946_192*time.Nanosecond ||
		estimate.Downtime != 2_912_493_664*time.Nanosecond {
		t.Fatalf("fixedRelocationEstimate() = %+v", estimate)
	}
}

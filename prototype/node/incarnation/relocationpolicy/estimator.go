package relocationpolicy

import "time"

// Arithmetic means of 54 successful Stage 2 pre-copy moves from S2-12..S2-22,
// cohort stage2-hetzner-fixed-20260923T021320Z (relocation-stages.csv).
// Stage 1 has no relocation measurements. These are policy model constants,
// not runtime deadlines; actual handovers still use measured execution.
const (
	relocationTotal    = 7_206_946_192 * time.Nanosecond
	relocationDowntime = 2_912_493_664 * time.Nanosecond
)

type RelocationEstimate struct {
	Total    time.Duration
	Downtime time.Duration
	Feasible bool
}

func fixedRelocationEstimate() RelocationEstimate {
	return RelocationEstimate{Total: relocationTotal, Downtime: relocationDowntime, Feasible: true}
}

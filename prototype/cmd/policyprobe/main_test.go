package main

import (
	"testing"

	"prototype/node/incarnation/relocationpolicy"
)

func TestProactiveProbeDefersBeyondNextEvaluation(t *testing.T) {
	local := relocationpolicy.ForecastSample{Rates: map[string]float64{"eu": 100}}
	remote := relocationpolicy.ForecastSample{Rates: map[string]float64{"us": 100}}
	data := input{Initial: "eu", Clusters: []string{"eu", "us"}, Samples: []snapshot{
		{At: 10, Forecast: relocationpolicy.Forecast{Samples: []relocationpolicy.ForecastSample{local, local, remote, remote, remote}}},
		{At: 20, Forecast: relocationpolicy.Forecast{Samples: []relocationpolicy.ForecastSample{local, remote, remote, remote}}},
	}}
	result := evaluate(data, relocationpolicy.ModeProactive, relocationpolicy.PricingFree)
	if len(result.Moves) != 1 || result.Moves[0].DecidedAt != 20 ||
		result.Moves[0].StartsAt <= 20 || result.Moves[0].StartsAt >= 30 ||
		result.Moves[0].To != "us" {
		t.Fatalf("probe should defer first proposal and reconsider at second tick: %+v", result.Moves)
	}
}

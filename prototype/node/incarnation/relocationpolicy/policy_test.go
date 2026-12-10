package relocationpolicy

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"prototype/internal/activationtypes"
)

func TestServingCostIsRequestSecondsForAsymmetricDemand(t *testing.T) {
	sample := ForecastSample{Rates: map[string]float64{"eu": 20, "us": 80}}
	want := (20*0.000432 + 80*0.106438) * 10
	if got := servingCost("eu", sample, 10*time.Second); math.Abs(got-want) > 1e-9 {
		t.Fatalf("servingCost() = %v, want %v", got, want)
	}
}

func TestMovementCostIsTriangularWaitArea(t *testing.T) {
	sample := ForecastSample{Rates: map[string]float64{"eu": 2, "us": 3}}
	if got := movementCost(PricingFree, sample, 2*time.Second); got != 0 {
		t.Fatalf("free movementCost() = %v, want zero", got)
	}
	if got := movementCost(PricingDemandWeighted, sample, 2*time.Second); got != 10 {
		t.Fatalf("aware movementCost() = %v, want 5 requests * 2 seconds mean wait", got)
	}
}

func TestProactiveFreeMovesWhenAwareRejectsShortBurst(t *testing.T) {
	forecast := Forecast{Samples: []ForecastSample{
		{Rates: map[string]float64{"us": 100}},
		{Rates: map[string]float64{"eu": 100}},
	}}
	free := EvaluateProactive("eu", []string{"eu", "us"}, forecast, 10*time.Second, PricingFree)
	aware := EvaluateProactive("eu", []string{"eu", "us"}, forecast, 10*time.Second, PricingDemandWeighted)
	if !free.Move || free.CandidateClusterID != "us" || aware.Move {
		t.Fatalf("free = %+v, aware = %+v", free, aware)
	}
}

func TestProactiveLaterMoveChargesDestinationServingDuringPause(t *testing.T) {
	forecast := Forecast{Samples: []ForecastSample{
		{Rates: map[string]float64{"eu": 100}},
		{Rates: map[string]float64{"us": 100}},
	}}
	step := 10 * time.Second
	serving := 100 * (step.Seconds()*0.000432 + step.Seconds()*0.000374 +
		relocationDowntime.Seconds()*(0.106497-0.000432))
	free := EvaluateProactive("eu", []string{"eu", "us"}, forecast, step, PricingFree)
	if !free.Move || free.CandidateClusterID != "us" || math.Abs(free.PredictedCost-serving) > 1e-6 {
		t.Fatalf("free decision = %+v, want deferred US move costing %v", free, serving)
	}
	if free.MoveAfter != step-relocationTotal {
		t.Fatalf("free MoveAfter = %s, want %s", free.MoveAfter, step-relocationTotal)
	}
	aware := EvaluateProactive("eu", []string{"eu", "us"}, forecast, step, PricingDemandWeighted)
	if aware.PredictedCost <= free.PredictedCost {
		t.Fatalf("aware cost should include cutover waiting: free=%+v aware=%+v", free, aware)
	}
}

func TestProactiveDoesNotRequireArbitraryImprovement(t *testing.T) {
	forecast := Forecast{Samples: []ForecastSample{{Rates: map[string]float64{"eu": 49, "us": 51}}}}
	decision := EvaluateProactive("eu", []string{"eu", "us"}, forecast, 10*time.Second, PricingFree)
	if !decision.Move || decision.CandidateClusterID != "us" {
		t.Fatalf("small but positive gain should move: %+v", decision)
	}
}

func TestProactivePricesLullBeforeSustainedShift(t *testing.T) {
	forecast := Forecast{Samples: make([]ForecastSample, 12)}
	for i := range forecast.Samples {
		at := 160 + i*10
		rates := map[string]float64{"eu": 2}
		if at >= 180 {
			rates = map[string]float64{"us": 100}
		} else if at >= 170 {
			rates = map[string]float64{"eu": 100}
		}
		forecast.Samples[i] = ForecastSample{Rates: rates}
	}
	free := EvaluateProactive("eu", []string{"eu", "us"}, forecast, 10*time.Second, PricingFree)
	aware := EvaluateProactive("eu", []string{"eu", "us"}, forecast, 10*time.Second, PricingDemandWeighted)
	if !free.Move || !aware.Move ||
		free.CandidateClusterID != "us" || aware.CandidateClusterID != "us" ||
		aware.MoveAfter >= free.MoveAfter {
		t.Fatalf("aware should propose an earlier move during lull than free: free=%+v aware=%+v", free, aware)
	}
}

func TestHTTPForecasterRequestsObjectAndSamplingWindow(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		query := request.URL.Query()
		if request.URL.Path != "/v1/forecast" || query.Get("object_kind") != "counter" ||
			query.Get("object_id") != "42" || query.Get("horizon_seconds") != "120" ||
			query.Get("step_seconds") != "10" {
			t.Errorf("unexpected forecast request %s?%s", request.URL.Path, request.URL.RawQuery)
		}
		_ = json.NewEncoder(response).Encode(Forecast{Scenario: "test", Samples: []ForecastSample{{Rates: map[string]float64{"eu": 10}}}})
	}))
	defer server.Close()
	forecast, err := NewHTTPForecaster(server.URL).Forecast(context.Background(), activationtypes.Key{Kind: "counter", ID: 42}, 2*time.Minute, 10*time.Second)
	if err != nil || forecast.Scenario != "test" || len(forecast.Samples) != 1 {
		t.Fatalf("Forecast() = (%+v, %v)", forecast, err)
	}
}

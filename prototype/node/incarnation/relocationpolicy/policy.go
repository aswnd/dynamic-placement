package relocationpolicy

import (
	"fmt"
	"sort"
	"time"

	"prototype/node/placementpolicy"
)

type Mode string

type MovementPricing string

const (
	ModeStatic    Mode = "static"
	ModeReactive  Mode = "reactive"
	ModeProactive Mode = "proactive"

	PricingFree           MovementPricing = "free"
	PricingDemandWeighted MovementPricing = "demand-weighted"
)

func ParseMode(value string) (Mode, error) {
	mode := Mode(value)
	switch mode {
	case ModeStatic, ModeReactive, ModeProactive:
		return mode, nil
	default:
		return "", fmt.Errorf("unknown placement policy %q (want static, reactive, or proactive)", value)
	}
}

func ParseMovementPricing(value string) (MovementPricing, error) {
	pricing := MovementPricing(value)
	switch pricing {
	case PricingFree, PricingDemandWeighted:
		return pricing, nil
	default:
		return "", fmt.Errorf("unknown movement pricing %q (want free or demand-weighted)", value)
	}
}

type Config struct {
	Mode            Mode
	MovementPricing MovementPricing
	Forecaster      Forecaster
	Clusters        []string
}

const (
	// The shortest alternating phase is two minutes, so this horizon sees one
	// complete phase while the ten-second step matches policy evaluation.
	forecastHorizon = 2 * time.Minute
	forecastStep    = 10 * time.Second
)

type ProactiveDecision struct {
	CandidateClusterID string
	Move               bool
	Reason             string
	MoveAfter          time.Duration
	CurrentCost        float64
	PredictedCost      float64
	EstimatedTotal     time.Duration
	EstimatedDowntime  time.Duration
	EstimateFeasible   bool
}

// EvaluateProactive finds a minimum cumulative request-latency path over the forecast.
// Demand-weighted integrates extra waiting during the measured-mean pause;
// free assumes zero interruption.
// The caller schedules the first move at its measured-mean total-time lead
// and replans before later transitions.
func EvaluateProactive(
	currentClusterID string,
	configuredClusters []string,
	forecast Forecast,
	step time.Duration,
	pricing MovementPricing,
) ProactiveDecision {
	clusters := normalizedClusters(currentClusterID, configuredClusters)
	decision := ProactiveDecision{CandidateClusterID: currentClusterID}
	if len(forecast.Samples) == 0 || step <= 0 {
		decision.Reason = "forecast_empty"
		return decision
	}
	if !distancesConfigured(clusters, forecast) {
		decision.Reason = "distance_unavailable"
		return decision
	}
	estimates := make([]RelocationEstimate, len(forecast.Samples))
	for index := range forecast.Samples {
		estimates[index] = fixedRelocationEstimate()
	}
	decision.setEstimate(estimates[0])

	clusterCount := len(clusters)
	back := make([][]int, len(forecast.Samples))
	for index := range back {
		back[index] = make([]int, clusterCount)
	}
	currentIndex := 0
	previous := make([]float64, clusterCount)
	for candidate := range clusters {
		previous[candidate] = servingCost(clusters[candidate], forecast.Samples[0], step)
		if candidate != currentIndex {
			preparation := estimates[0].Total - estimates[0].Downtime
			previous[candidate] += (distanceWeightedCost(currentClusterID, forecast.Samples[0].Rates) -
				distanceWeightedCost(clusters[candidate], forecast.Samples[0].Rates)) * preparation.Seconds()
			previous[candidate] += movementCost(pricing, forecast.Samples[0], estimates[0].Downtime)
		}
	}
	for sampleIndex := 1; sampleIndex < len(forecast.Samples); sampleIndex++ {
		next := make([]float64, clusterCount)
		for candidate := range clusters {
			best := previous[candidate]
			bestPrevious := candidate
			for source := range clusters {
				cost := previous[source]
				if source != candidate {
					// A later transition completes at this sample boundary: its
					// preparation and pause happen in the preceding sample.
					pauseSample := forecast.Samples[sampleIndex-1]
					cost += movementCost(pricing, pauseSample, estimates[sampleIndex].Downtime)
					cost += (distanceWeightedCost(clusters[candidate], pauseSample.Rates) -
						distanceWeightedCost(clusters[source], pauseSample.Rates)) * estimates[sampleIndex].Downtime.Seconds()
				}
				if cost < best {
					best = cost
					bestPrevious = source
				}
			}
			next[candidate] = best + servingCost(clusters[candidate], forecast.Samples[sampleIndex], step)
			back[sampleIndex][candidate] = bestPrevious
		}
		previous = next
	}

	bestFinal := 0
	for candidate := 1; candidate < clusterCount; candidate++ {
		if previous[candidate] < previous[bestFinal] {
			bestFinal = candidate
		}
	}
	decision.PredictedCost = previous[bestFinal]
	for _, sample := range forecast.Samples {
		decision.CurrentCost += servingCost(currentClusterID, sample, step)
	}
	if decision.PredictedCost >= decision.CurrentCost {
		decision.Reason = "current_cluster_optimal"
		return decision
	}

	path := make([]int, len(forecast.Samples))
	path[len(path)-1] = bestFinal
	for sampleIndex := len(path) - 1; sampleIndex > 0; sampleIndex-- {
		path[sampleIndex-1] = back[sampleIndex][path[sampleIndex]]
	}
	if path[0] != currentIndex {
		decision.setEstimate(estimates[0])
		decision.CandidateClusterID = clusters[path[0]]
		decision.Move = true
		decision.Reason = "forecast_path_moves_now"
		return decision
	}
	for sampleIndex := 1; sampleIndex < len(path); sampleIndex++ {
		if path[sampleIndex] != path[sampleIndex-1] {
			decision.setEstimate(estimates[sampleIndex])
			decision.CandidateClusterID = clusters[path[sampleIndex]]
			transitionAfter := time.Duration(sampleIndex) * step
			startAfter := max(time.Duration(0), transitionAfter-estimates[sampleIndex].Total)
			decision.Move = true
			decision.MoveAfter = startAfter
			decision.Reason = "forecast_path_moves_now"
			return decision
		}
	}
	decision.Reason = "current_cluster_optimal"
	return decision
}

func (d *ProactiveDecision) setEstimate(estimate RelocationEstimate) {
	d.EstimatedTotal = estimate.Total
	d.EstimatedDowntime = estimate.Downtime
	d.EstimateFeasible = estimate.Feasible
}

func normalizedClusters(current string, configured []string) []string {
	seen := map[string]bool{current: true}
	others := make([]string, 0, len(configured))
	for _, cluster := range configured {
		if cluster == "" || seen[cluster] {
			continue
		}
		seen[cluster] = true
		others = append(others, cluster)
	}
	sort.Strings(others)
	return append([]string{current}, others...)
}

func servingCost(cluster string, sample ForecastSample, step time.Duration) float64 {
	return distanceWeightedCost(cluster, sample.Rates) * step.Seconds()
}

func distanceWeightedCost(cluster string, weights map[string]float64) float64 {
	var weightedRate float64
	for origin, weight := range weights {
		if weight > 0 {
			distance, _ := placementpolicy.ClusterDistance(origin, cluster)
			weightedRate += weight * distance / 1000
		}
	}
	return weightedRate
}

func distancesConfigured(clusters []string, forecast Forecast) bool {
	for _, sample := range forecast.Samples {
		if !distancesConfiguredForWeights(clusters, sample.Rates) {
			return false
		}
	}
	return true
}

func distancesConfiguredForWeights(clusters []string, weights map[string]float64) bool {
	for origin, weight := range weights {
		if weight <= 0 {
			continue
		}
		for _, cluster := range clusters {
			if _, ok := placementpolicy.ClusterDistance(origin, cluster); !ok {
				return false
			}
		}
	}
	return true
}

// The extra waiting area for constant demand is rate * downtime² / 2.
// Baseline request latency is charged by servingCost, not again here.
func movementCost(pricing MovementPricing, sample ForecastSample, downtime time.Duration) float64 {
	if pricing == PricingFree {
		return 0
	}
	return totalRequestRate(sample) * downtime.Seconds() * downtime.Seconds() / 2
}

func totalRequestRate(sample ForecastSample) float64 {
	total := 0.0
	for _, rate := range sample.Rates {
		if rate > 0 {
			total += rate
		}
	}
	return total
}

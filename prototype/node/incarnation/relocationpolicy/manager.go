package relocationpolicy

import (
	"context"
	"log"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"prototype/internal/activationtypes"
	"prototype/internal/eventlog"
)

const (
	evaluationInterval         = 10 * time.Second
	distributionUploadInterval = 10 * time.Second
	// A 30-second half-life lets the controller react within roughly one minute
	// to a complete regional shift and within one two-minute phase of the
	// oscillating workload, while still smoothing individual requests.
	distributionHalfLife = 30 * time.Second
	commandBuffer        = 1024
)

type Observation struct {
	Key             activationtypes.Key
	ObjectEpoch     uint64
	OriginClusterID string
}

type Recommendation struct {
	RecommendationID string
	Key              activationtypes.Key
	ObjectEpoch      uint64
	TargetClusterID  string
	Policy           Mode
	MoveAt           time.Time
}

type Decision struct {
	CandidateClusterID string
	Move               bool
	Reason             string
	TotalWeight        float64
	CandidateWeight    float64
	CurrentWeight      float64
	PredictedCost      float64
	CurrentCost        float64
	EstimatedTotal     time.Duration
	EstimatedDowntime  time.Duration
}

type distribution struct {
	epoch               uint64
	revision            uint64
	updatedAt           time.Time
	weights             map[string]float64
	loaded              bool
	loadingEpoch        uint64
	pendingObservations uint64
	persistedRevision   uint64
	uploadCtx           context.Context
	cancelUpload        context.CancelFunc
}

type observeCommand struct{ observation Observation }
type loadResultCommand struct {
	key      activationtypes.Key
	epoch    uint64
	snapshot Snapshot
	found    bool
	err      error
}
type snapshotCommand struct{ response chan []Snapshot }
type persistedCommand struct {
	key      activationtypes.Key
	epoch    uint64
	revision uint64
}
type advanceCommand struct {
	key       activationtypes.Key
	fromEpoch uint64
	toEpoch   uint64
}
type releaseCommand struct {
	key   activationtypes.Key
	epoch uint64
}

type Manager struct {
	clusterID       string
	store           *Store
	mode            Mode
	movementPricing MovementPricing
	forecaster      Forecaster
	clusters        []string
	commands        chan any
	recommendations chan Recommendation
	startOnce       sync.Once
	droppedInvalid  atomic.Uint64
	droppedContext  atomic.Uint64
	droppedFull     atomic.Uint64
	droppedTotal    atomic.Uint64
}

func New(clusterID string, store *Store) *Manager {
	return NewConfigured(clusterID, store, Config{Mode: ModeReactive})
}

func NewConfigured(clusterID string, store *Store, config Config) *Manager {
	if config.Mode == "" {
		config.Mode = ModeReactive
	}
	if config.MovementPricing == "" {
		config.MovementPricing = PricingDemandWeighted
	}
	return &Manager{
		clusterID:       clusterID,
		store:           store,
		mode:            config.Mode,
		movementPricing: config.MovementPricing,
		forecaster:      config.Forecaster,
		clusters:        normalizedClusters(clusterID, config.Clusters),
		commands:        make(chan any, commandBuffer),
		recommendations: make(chan Recommendation, commandBuffer),
	}
}

func (m *Manager) Start(ctx context.Context) {
	m.startOnce.Do(func() {
		go m.runState(ctx)
		go m.runDistributionUploads(ctx)
		switch m.mode {
		case ModeStatic:
			go m.runStaticPolicy(ctx)
		case ModeProactive:
			go m.runProactivePolicy(ctx)
		default:
			go m.runReactivePolicy(ctx)
		}
	})
}

func (m *Manager) Recommendations() <-chan Recommendation { return m.recommendations }

func (m *Manager) Record(ctx context.Context, observation Observation) {
	if observation.ObjectEpoch == 0 || observation.OriginClusterID == "" {
		m.recordDroppedObservation(&m.droppedInvalid)
		return
	}
	select {
	case <-ctx.Done():
		m.recordDroppedObservation(&m.droppedContext)
		return
	default:
	}
	select {
	case m.commands <- observeCommand{observation: observation}:
	case <-ctx.Done():
		m.recordDroppedObservation(&m.droppedContext)
	default:
		m.recordDroppedObservation(&m.droppedFull)
	}
}

func (m *Manager) recordDroppedObservation(reason *atomic.Uint64) {
	reason.Add(1)
	m.droppedTotal.Add(1)
}

func (m *Manager) reportDroppedObservations() {
	invalid := m.droppedInvalid.Swap(0)
	contextClosed := m.droppedContext.Swap(0)
	bufferFull := m.droppedFull.Swap(0)
	if invalid+contextClosed+bufferFull == 0 {
		return
	}
	eventlog.Emit("policy_observations_dropped",
		"policy", string(m.mode),
		"current_cluster_id", m.clusterID,
		"count", invalid+contextClosed+bufferFull,
		"dropped_total", m.droppedTotal.Load(),
		"invalid_count", invalid,
		"context_closed_count", contextClosed,
		"buffer_full_count", bufferFull,
	)
}

func (m *Manager) AdvanceEpoch(ctx context.Context, key activationtypes.Key, fromEpoch, toEpoch uint64) {
	select {
	case m.commands <- advanceCommand{key: key, fromEpoch: fromEpoch, toEpoch: toEpoch}:
	case <-ctx.Done():
	}
}

func (m *Manager) Release(ctx context.Context, key activationtypes.Key, epoch uint64) {
	select {
	case m.commands <- releaseCommand{key: key, epoch: epoch}:
	case <-ctx.Done():
	}
}

func (m *Manager) runState(ctx context.Context) {
	distributions := make(map[activationtypes.Key]*distribution)
	for {
		select {
		case <-ctx.Done():
			return
		case raw := <-m.commands:
			switch command := raw.(type) {
			case observeCommand:
				m.observe(ctx, distributions, command.observation)
			case loadResultCommand:
				m.finishLoad(distributions, command)
			case snapshotCommand:
				command.response <- snapshots(distributions, time.Now())
			case persistedCommand:
				if current := distributions[command.key]; current != nil && current.epoch == command.epoch {
					current.persistedRevision = max(current.persistedRevision, command.revision)
				}
			case advanceCommand:
				if current := distributions[command.key]; current != nil && current.epoch == command.fromEpoch {
					current.epoch = command.toEpoch
					current.persistedRevision = 0
				}
			case releaseCommand:
				if current := distributions[command.key]; current != nil && current.epoch == command.epoch {
					current.cancelUpload()
					delete(distributions, command.key)
				}
			}
		}
	}
}

func (m *Manager) observe(ctx context.Context, distributions map[activationtypes.Key]*distribution, observation Observation) {
	current := m.distributionFor(ctx, distributions, observation.Key, observation.ObjectEpoch)
	if current == nil {
		return
	}
	now := time.Now()
	decay(current, now)
	current.weights[observation.OriginClusterID]++
	current.revision++
	m.startLoadIfNeeded(ctx, observation.Key, current)
}

func (m *Manager) distributionFor(
	ctx context.Context,
	distributions map[activationtypes.Key]*distribution,
	key activationtypes.Key,
	epoch uint64,
) *distribution {
	current := distributions[key]
	if current != nil && epoch < current.epoch {
		return nil
	}
	if current == nil {
		uploadCtx, cancelUpload := context.WithCancel(ctx)
		current = &distribution{
			epoch: epoch, updatedAt: time.Now(), weights: make(map[string]float64),
			uploadCtx: uploadCtx, cancelUpload: cancelUpload,
		}
		distributions[key] = current
	} else if epoch > current.epoch {
		current.epoch = epoch
		current.persistedRevision = 0
		if !current.loaded {
			current.loadingEpoch = 0
		}
	}
	return current
}

func (m *Manager) startLoadIfNeeded(ctx context.Context, key activationtypes.Key, current *distribution) {
	if !current.loaded {
		current.pendingObservations++
		if current.loadingEpoch == 0 {
			current.loadingEpoch = current.epoch
			go m.load(ctx, key, current.epoch)
		}
	}
}

func (m *Manager) load(ctx context.Context, key activationtypes.Key, epoch uint64) {
	snapshot, found, err := m.store.Latest(ctx, key, epoch)
	result := loadResultCommand{key: key, epoch: epoch, snapshot: snapshot, found: found, err: err}
	select {
	case m.commands <- result:
	case <-ctx.Done():
	}
}

func (m *Manager) finishLoad(distributions map[activationtypes.Key]*distribution, result loadResultCommand) {
	current := distributions[result.key]
	if current == nil || current.epoch != result.epoch || current.loadingEpoch != result.epoch {
		return
	}
	current.loadingEpoch = 0
	if result.err != nil {
		return
	}
	if result.found {
		now := time.Now()
		loaded := distribution{updatedAt: result.snapshot.UpdatedAt, weights: cloneWeights(result.snapshot.Weights)}
		decay(&loaded, now)
		decay(current, now)
		for clusterID, weight := range loaded.weights {
			current.weights[clusterID] += weight
		}
		current.revision = result.snapshot.Revision + current.pendingObservations
		current.persistedRevision = result.snapshot.Revision
	}
	current.loaded = true
	current.pendingObservations = 0
}

func snapshots(distributions map[activationtypes.Key]*distribution, now time.Time) []Snapshot {
	result := make([]Snapshot, 0, len(distributions))
	for key, current := range distributions {
		if !current.loaded {
			continue
		}
		decay(current, now)
		result = append(result, snapshotOf(key, current))
	}
	return result
}

func snapshotOf(key activationtypes.Key, current *distribution) Snapshot {
	return Snapshot{
		Version: 1, ObjectKind: key.Kind, ObjectID: key.ID, ObjectEpoch: current.epoch,
		Revision: current.revision, UpdatedAt: current.updatedAt, Weights: cloneWeights(current.weights),
		persistedRevision: current.persistedRevision, uploadContext: current.uploadCtx,
	}
}

func (m *Manager) runDistributionUploads(ctx context.Context) {
	ticker := time.NewTicker(distributionUploadInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !m.uploadDistributions(ctx) {
				return
			}
		}
	}
}

func (m *Manager) uploadDistributions(ctx context.Context) bool {
	current, ok := m.currentSnapshots(ctx)
	if !ok {
		return false
	}
	for _, snapshot := range current {
		if snapshot.Revision <= snapshot.persistedRevision {
			continue
		}
		uploadCtx := snapshot.uploadContext
		if uploadCtx == nil {
			uploadCtx = ctx
		}
		if err := m.store.Put(uploadCtx, snapshot); err != nil {
			if uploadCtx.Err() != nil && ctx.Err() == nil {
				continue
			}
			log.Printf("upload relocation distribution %s/%d epoch %d: %v", snapshot.ObjectKind, snapshot.ObjectID, snapshot.ObjectEpoch, err)
			continue
		}
		m.markPersisted(ctx, snapshot)
	}
	return true
}

func (m *Manager) runReactivePolicy(ctx context.Context) {
	ticker := time.NewTicker(evaluationInterval)
	defer ticker.Stop()
	defer close(m.recommendations)
	defer m.reportDroppedObservations()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.reportDroppedObservations()
			response := make(chan []Snapshot, 1)
			select {
			case m.commands <- snapshotCommand{response: response}:
			case <-ctx.Done():
				return
			}
			var current []Snapshot
			select {
			case current = <-response:
			case <-ctx.Done():
				return
			}
			for _, snapshot := range current {
				estimate := fixedRelocationEstimate()
				decision := Evaluate(m.clusterID, m.clusters, snapshot.Weights, m.movementPricing)
				result := "stay"
				recommendationID := ""
				if decision.Move {
					var err error
					recommendationID, err = eventlog.NewID()
					if err != nil {
						decision.Move = false
						decision.Reason = "recommendation_id_unavailable"
						log.Printf("create relocation recommendation ID for %s/%d: %v", snapshot.ObjectKind, snapshot.ObjectID, err)
					} else {
						result = "relocate"
					}
				}
				eventlog.Emit("policy_decision",
					"policy", "reactive",
					"movement_pricing", string(m.movementPricing),
					"recommendation_id", recommendationID,
					"object_kind", snapshot.ObjectKind,
					"object_id", snapshot.ObjectID,
					"object_epoch", snapshot.ObjectEpoch,
					"revision", snapshot.Revision,
					"current_cluster_id", m.clusterID,
					"candidate_cluster_id", decision.CandidateClusterID,
					"decision", result,
					"reason", decision.Reason,
					"weights", cloneWeights(snapshot.Weights),
					"total_weight", decision.TotalWeight,
					"candidate_weight", decision.CandidateWeight,
					"current_weight", decision.CurrentWeight,
					"estimated_relocation_total_seconds", estimate.Total.Seconds(),
					"estimated_relocation_downtime_seconds", estimate.Downtime.Seconds(),
					"relocation_feasible", estimate.Feasible,
					"predicted_latency_seconds", decision.PredictedCost,
					"predicted_latency_before_seconds", decision.CurrentCost,
					"predicted_latency_reduction_seconds", decision.CurrentCost-decision.PredictedCost,
				)
				if decision.Move {
					recommendation := Recommendation{
						RecommendationID: recommendationID,
						Key:              activationtypes.Key{Kind: snapshot.ObjectKind, ID: snapshot.ObjectID},
						ObjectEpoch:      snapshot.ObjectEpoch, TargetClusterID: decision.CandidateClusterID,
						Policy: ModeReactive,
					}
					select {
					case m.recommendations <- recommendation:
					case <-ctx.Done():
						return
					}
				}
			}
		}
	}
}

func (m *Manager) runStaticPolicy(ctx context.Context) {
	defer close(m.recommendations)
	<-ctx.Done()
}

func (m *Manager) runProactivePolicy(ctx context.Context) {
	ticker := time.NewTicker(evaluationInterval)
	defer ticker.Stop()
	defer close(m.recommendations)
	defer m.reportDroppedObservations()
	for {
		select {
		case <-ctx.Done():
			return
		case tick := <-ticker.C:
			m.reportDroppedObservations()
			current, ok := m.currentSnapshots(ctx)
			if !ok {
				return
			}
			for _, snapshot := range current {
				key := activationtypes.Key{Kind: snapshot.ObjectKind, ID: snapshot.ObjectID}
				if m.forecaster == nil {
					log.Printf("forecast placement for %s/%d: forecast client is absent", key.Kind, key.ID)
					continue
				}
				forecastRequestedAt := time.Now()
				forecast, err := m.forecaster.Forecast(ctx, key, forecastHorizon, forecastStep)
				if err != nil {
					log.Printf("forecast placement for %s/%d: %v", key.Kind, key.ID, err)
					eventlog.Emit("policy_decision",
						"policy", string(ModeProactive),
						"movement_pricing", string(m.movementPricing),
						"object_kind", key.Kind,
						"object_id", key.ID,
						"object_epoch", snapshot.ObjectEpoch,
						"current_cluster_id", m.clusterID,
						"candidate_cluster_id", m.clusterID,
						"decision", "stay",
						"reason", "forecast_unavailable",
					)
					continue
				}
				decision := EvaluateProactive(
					m.clusterID, m.clusters, forecast, forecastStep,
					m.movementPricing,
				)
				moveAt := proactiveMoveAt(&decision, forecastRequestedAt, tick.Add(evaluationInterval), time.Now())
				result := "stay"
				recommendationID := ""
				if decision.Move {
					var err error
					recommendationID, err = eventlog.NewID()
					if err != nil {
						decision.Move = false
						decision.Reason = "recommendation_id_unavailable"
						log.Printf("create relocation recommendation ID for %s/%d: %v", key.Kind, key.ID, err)
					} else {
						result = "relocate"
					}
				}
				eventlog.Emit("policy_decision",
					"policy", string(ModeProactive),
					"movement_pricing", string(m.movementPricing),
					"recommendation_id", recommendationID,
					"object_kind", key.Kind,
					"object_id", key.ID,
					"object_epoch", snapshot.ObjectEpoch,
					"current_cluster_id", m.clusterID,
					"candidate_cluster_id", decision.CandidateClusterID,
					"decision", result,
					"reason", decision.Reason,
					"forecast_scenario", forecast.Scenario,
					"forecast_issue_index", forecast.IssueIndex,
					"forecast_horizon_seconds", forecastHorizon.Seconds(),
					"forecast_step_seconds", forecastStep.Seconds(),
					"planned_move_after_seconds", decision.MoveAfter.Seconds(),
					"estimated_relocation_total_seconds", decision.EstimatedTotal.Seconds(),
					"estimated_relocation_downtime_seconds", decision.EstimatedDowntime.Seconds(),
					"relocation_feasible", decision.EstimateFeasible,
					"predicted_latency_seconds", decision.PredictedCost,
					"predicted_latency_before_seconds", decision.CurrentCost,
					"predicted_latency_reduction_seconds", decision.CurrentCost-decision.PredictedCost,
				)
				if !decision.Move {
					continue
				}
				recommendation := Recommendation{
					RecommendationID: recommendationID,
					Key:              key, ObjectEpoch: snapshot.ObjectEpoch,
					TargetClusterID: decision.CandidateClusterID, Policy: ModeProactive,
					MoveAt: moveAt,
				}
				select {
				case m.recommendations <- recommendation:
				case <-ctx.Done():
					return
				}
			}
		}
	}
}

// An immediate move has no scheduled start. Later moves must still be ahead
// of evaluation and inside the current control-loop iteration.
func proactiveMoveAt(decision *ProactiveDecision, requestedAt, nextTick, now time.Time) time.Time {
	if !decision.Move || decision.MoveAfter <= 0 {
		return time.Time{}
	}
	moveAt := requestedAt.Add(decision.MoveAfter)
	if !moveAt.After(now) || !moveAt.Before(nextTick) {
		decision.Move = false
		decision.Reason = "forecast_path_defers_move"
		return time.Time{}
	}
	return moveAt
}

func (m *Manager) currentSnapshots(ctx context.Context) ([]Snapshot, bool) {
	response := make(chan []Snapshot, 1)
	select {
	case m.commands <- snapshotCommand{response: response}:
	case <-ctx.Done():
		return nil, false
	}
	select {
	case current := <-response:
		return current, true
	case <-ctx.Done():
		return nil, false
	}
}

func (m *Manager) markPersisted(ctx context.Context, snapshot Snapshot) {
	command := persistedCommand{
		key:   activationtypes.Key{Kind: snapshot.ObjectKind, ID: snapshot.ObjectID},
		epoch: snapshot.ObjectEpoch, revision: snapshot.Revision,
	}
	select {
	case m.commands <- command:
	case <-ctx.Done():
	}
}

func Decide(currentClusterID string, weights map[string]float64) (string, bool) {
	clusters := make([]string, 0, len(weights))
	for clusterID := range weights {
		clusters = append(clusters, clusterID)
	}
	decision := Evaluate(currentClusterID, clusters, weights, PricingDemandWeighted)
	if !decision.Move {
		return "", false
	}
	return decision.CandidateClusterID, true
}

func Evaluate(
	currentClusterID string,
	configuredClusters []string,
	weights map[string]float64,
	pricing MovementPricing,
) Decision {
	estimate := fixedRelocationEstimate()
	clusters := normalizedClusters(currentClusterID, configuredClusters)
	var total float64
	for _, weight := range weights {
		total += max(0, weight)
	}
	requestRateScale := math.Ln2 / distributionHalfLife.Seconds()
	window := requestRateScale * forecastHorizon.Seconds()
	currentCost := distanceWeightedCost(currentClusterID, weights) * window
	decision := Decision{
		CandidateClusterID: currentClusterID,
		TotalWeight:        total,
		CandidateWeight:    max(0, weights[currentClusterID]),
		CurrentWeight:      max(0, weights[currentClusterID]),
		PredictedCost:      currentCost,
		CurrentCost:        currentCost,
		EstimatedTotal:     estimate.Total,
		EstimatedDowntime:  estimate.Downtime,
	}
	if !distancesConfiguredForWeights(clusters, weights) {
		decision.Reason = "distance_unavailable"
		return decision
	}
	if !estimate.Feasible {
		decision.Reason = "relocation_not_feasible"
		return decision
	}

	rates := make(map[string]float64, len(weights))
	for origin, weight := range weights {
		rates[origin] = max(0, weight) * requestRateScale
	}
	bestCost := decision.CurrentCost
	for _, clusterID := range clusters[1:] {
		cost := distanceWeightedCost(clusterID, weights)*window + movementCost(pricing, ForecastSample{Rates: rates}, estimate.Downtime)
		preparation := estimate.Total.Seconds() - estimate.Downtime.Seconds()
		cost += (distanceWeightedCost(currentClusterID, weights) - distanceWeightedCost(clusterID, weights)) * requestRateScale * preparation
		if cost < bestCost {
			bestCost = cost
			decision.CandidateClusterID = clusterID
		}
	}
	decision.CandidateWeight = max(0, weights[decision.CandidateClusterID])
	decision.PredictedCost = bestCost
	if decision.CandidateClusterID == currentClusterID {
		decision.Reason = "current_cluster_optimal"
		return decision
	}
	decision.Move = true
	decision.Reason = "latency_reduction"
	return decision
}

func decay(current *distribution, now time.Time) {
	if current.updatedAt.IsZero() {
		current.updatedAt = now
		return
	}
	elapsed := now.Sub(current.updatedAt)
	if elapsed <= 0 {
		return
	}
	factor := math.Exp2(-float64(elapsed) / float64(distributionHalfLife))
	for clusterID, weight := range current.weights {
		weight *= factor
		if weight < 1e-9 {
			delete(current.weights, clusterID)
		} else {
			current.weights[clusterID] = weight
		}
	}
	current.updatedAt = now
}

func cloneWeights(weights map[string]float64) map[string]float64 {
	clone := make(map[string]float64, len(weights))
	for clusterID, weight := range weights {
		clone[clusterID] = weight
	}
	return clone
}

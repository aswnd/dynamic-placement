package incarnation

import (
	"log"
	"time"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/eventlog"
	"prototype/node/incarnation/relocationpolicy"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func (r *Incarnation) StartRelocationPolicy() {
	r.relocationPolicyOnce.Do(func() {
		r.relocationPolicy.Start(r.fenceCtx)
		go r.runRelocationPolicy()
	})
}

func (r *Incarnation) runRelocationPolicy() {
	for recommendation := range r.relocationPolicy.Recommendations() {
		if !recommendation.MoveAt.IsZero() {
			go r.executeScheduledPolicyRecommendation(recommendation)
			continue
		}
		r.applyPolicyRecommendation(recommendation)
	}
}

func (r *Incarnation) executeScheduledPolicyRecommendation(recommendation relocationpolicy.Recommendation) {
	delay := time.Until(recommendation.MoveAt)
	if delay <= 0 {
		eventlog.Emit("policy_action",
			"policy", string(recommendation.Policy),
			"recommendation_id", recommendation.RecommendationID,
			"object_kind", recommendation.Key.Kind,
			"object_id", recommendation.Key.ID,
			"object_epoch", recommendation.ObjectEpoch,
			"candidate_cluster_id", recommendation.TargetClusterID,
			"decision", "skip",
			"reason", "scheduled_start_elapsed",
		)
		return
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-r.fenceCtx.Done():
		return
	case <-timer.C:
	}
	if r.fenceCtx.Err() == nil {
		r.applyPolicyRecommendation(recommendation)
	}
}

func (r *Incarnation) applyPolicyRecommendation(recommendation relocationpolicy.Recommendation) {
	policy := recommendation.Policy
	if policy == "" {
		policy = relocationpolicy.ModeReactive
	}
	placement, reason := r.policyRelocationPlacement(recommendation)
	if placement == nil {
		eventlog.Emit("policy_action",
			"policy", string(policy),
			"recommendation_id", recommendation.RecommendationID,
			"object_kind", recommendation.Key.Kind,
			"object_id", recommendation.Key.ID,
			"object_epoch", recommendation.ObjectEpoch,
			"candidate_cluster_id", recommendation.TargetClusterID,
			"decision", "skip",
			"reason", reason,
		)
		return
	}
	eventlog.Emit("policy_action",
		"policy", string(policy),
		"recommendation_id", recommendation.RecommendationID,
		"object_kind", placement.GetObjectKind(),
		"object_id", placement.GetObjectId(),
		"object_epoch", placement.GetObjectEpoch(),
		"current_runtime_id", placement.GetRuntimeId(),
		"current_cluster_id", placement.GetClusterId(),
		"candidate_cluster_id", recommendation.TargetClusterID,
		"decision", "execute",
		"reason", reason,
	)
	go r.executePolicyRelocation(placement, recommendation.TargetClusterID, recommendation.RecommendationID)
}

func (r *Incarnation) executePolicyRelocation(
	placement *nodev1.Placement,
	targetClusterID string,
	recommendationID string,
) {
	err := r.relocateObject(r.fenceCtx, placement, targetClusterID, recommendationID)
	if err != nil && r.fenceCtx.Err() == nil && status.Code(err) != codes.Aborted &&
		status.Code(err) != codes.Unavailable {
		log.Printf("policy relocation %s/%d to cluster %s: %v", placement.GetObjectKind(),
			placement.GetObjectId(), targetClusterID, err)
	}
}

func (r *Incarnation) policyRelocationPlacement(recommendation relocationpolicy.Recommendation) (*nodev1.Placement, string) {
	r.activationsMu.Lock()
	defer r.activationsMu.Unlock()
	state := r.activations[recommendation.Key]
	switch {
	case state == nil || state.activation == nil:
		return nil, "activation_unavailable"
	case state.placement == nil:
		return nil, "placement_unavailable"
	case state.relocating:
		return nil, "already_relocating"
	case state.draining:
		return nil, "activation_draining"
	case state.placement.GetObjectEpoch() != recommendation.ObjectEpoch:
		return nil, "object_epoch_changed"
	}
	return proto.Clone(state.placement).(*nodev1.Placement), "recommendation_accepted"
}

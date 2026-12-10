package activation

import "strconv"

func (o *Activation) hitFailpoint(name string, attrs ...any) {
	values := make([]any, 0, len(attrs)+8)
	values = append(values,
		"object_kind", o.key.Kind,
		"object_id", o.key.ID,
		"object_epoch", o.placement.GetObjectEpoch(),
		"serving_runtime_id", o.placement.GetRuntimeId(),
		"serving_lease_id", o.placement.GetLeaseId(),
		"incarnation_id", o.placement.GetRuntimeId()+":"+strconv.FormatInt(o.placement.GetLeaseId(), 10),
		"activation_generation", o.activationGeneration,
	)
	values = append(values, attrs...)
	o.failpoints.Hit(name, values...)
}

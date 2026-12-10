package incarnation

import (
	"strconv"

	nodev1 "prototype/api/node/v1"
)

func (r *Incarnation) hitFailpoint(name string, placement *nodev1.Placement, attrs ...any) {
	values := make([]any, 0, len(attrs)+6)
	values = append(values,
		"object_kind", placement.GetObjectKind(),
		"object_id", placement.GetObjectId(),
		"object_epoch", placement.GetObjectEpoch(),
		"serving_runtime_id", r.runtimeID,
		"serving_lease_id", r.leaseIDValue(),
		"incarnation_id", r.runtimeID+":"+strconv.FormatInt(r.leaseIDValue(), 10),
	)
	values = append(values, attrs...)
	r.activationDependencies.Failpoints.Hit(name, values...)
}

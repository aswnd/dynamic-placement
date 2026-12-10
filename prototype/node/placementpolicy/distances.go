package placementpolicy

// clusterDistances contains request round-trip times in milliseconds from each
// region's load generator to each region's system node. Both ordering and
// magnitude matter because relocation policy weights request rates by these
// values.
var clusterDistances = map[string]map[string]float64{
	"eu": {
		"eu": 0.432,
		"us": 106.497,
		"ap": 172.898,
	},
	"us": {
		"eu": 106.438,
		"us": 0.374,
		"ap": 218.005,
	},
	"ap": {
		"eu": 172.734,
		"us": 223.107,
		"ap": 0.384,
	},
}

// ClusterDistance returns the configured request round-trip time in milliseconds
// from one region to another.
func ClusterDistance(from, to string) (float64, bool) {
	distances, ok := clusterDistances[from]
	if !ok {
		return 0, false
	}
	distance, ok := distances[to]
	return distance, ok
}

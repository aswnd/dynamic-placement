package incarnation

import "fmt"

type RelocationMode string

const (
	RelocationModeReleaseThenAssign      RelocationMode = "release-then-assign"
	RelocationModeReleaseThenAssignEager RelocationMode = "release-then-assign-eager"
	RelocationModePrecopy                RelocationMode = "precopy"
)

func ParseRelocationMode(value string) (RelocationMode, error) {
	mode := RelocationMode(value)
	switch mode {
	case RelocationModeReleaseThenAssign, RelocationModeReleaseThenAssignEager, RelocationModePrecopy:
		return mode, nil
	default:
		return "", fmt.Errorf(
			"must be one of %q, %q, or %q",
			RelocationModeReleaseThenAssign,
			RelocationModeReleaseThenAssignEager,
			RelocationModePrecopy,
		)
	}
}

package validation

import "errors"

func ValidateClusterID(clusterID string) (string, error) {
	if clusterID == "" {
		return "", errors.New("cluster ID is required")
	}
	if !validChars(clusterID) {
		return "", errors.New("cluster ID must contain only letters, digits and '-'")
	}
	return clusterID, nil
}

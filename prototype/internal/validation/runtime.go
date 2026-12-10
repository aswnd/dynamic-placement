package validation

import "errors"

func ValidateRuntimeID(runtimeID string) (string, error) {
	if runtimeID == "" {
		return "", errors.New("runtime ID is required")
	}
	if !validChars(runtimeID) {
		return "", errors.New("runtime ID must contain only letters, digits and '-'")
	}
	return runtimeID, nil
}

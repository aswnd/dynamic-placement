package validation

import (
	"errors"
	"strings"
)

func ValidateObjectKind(kind string) (string, error) {
	if kind == "" {
		return "", errors.New("object kind is required")
	}
	if !validChars(kind) {
		return "", errors.New("object kind must contain only letters, digits and '-'")
	}
	if kind[0] >= '0' && kind[0] <= '9' {
		return "", errors.New("object kind must not start with a digit")
	}
	return strings.ToLower(kind), nil
}

func ValidateObjectMethod(method string) (string, error) {
	if method == "" {
		return "", errors.New("object method is required")
	}
	if !validChars(method) {
		return "", errors.New("object method must contain only letters, digits and '-'")
	}
	return strings.ToLower(method), nil
}

func validChars(value string) bool {
	for i := 0; i < len(value); i++ {
		character := value[i]
		if (character < 'a' || character > 'z') &&
			(character < 'A' || character > 'Z') &&
			(character < '0' || character > '9') &&
			(character != '-') {
			return false
		}
	}

	return true
}

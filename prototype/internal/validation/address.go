package validation

import (
	"errors"
	"net"
	"strconv"
	"strings"
)

const dnsTargetPrefix = "dns:///"

func ValidateAddress(address string, requireHost bool) (string, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil || requireHost && host == "" {
		return "", errors.New("must be a valid host:port")
	}

	portNumber, err := strconv.ParseUint(port, 10, 16)
	if err != nil || portNumber == 0 {
		return "", errors.New("must contain a valid TCP port")
	}
	return address, nil
}

func ValidateGRPCAddress(address string) (string, error) {
	address = strings.TrimPrefix(address, dnsTargetPrefix)
	address, err := ValidateAddress(address, true)
	if err != nil {
		return "", err
	}
	return dnsTargetPrefix + address, nil
}

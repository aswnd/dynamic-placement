package grpcidentity

import "fmt"

func Node(runtimeID string) string {
	return fmt.Sprintf("node:%s", runtimeID)
}

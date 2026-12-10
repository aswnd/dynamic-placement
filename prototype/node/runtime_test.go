package node

import (
	"context"
	"testing"

	nodev1 "prototype/api/node/v1"
	"prototype/node/incarnation"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestInvokeWithoutActiveIncarnation(t *testing.T) {
	node := &Node{}

	_, err := node.invokeThisIncarnation(context.Background(), &nodev1.InternalInvokeRequest{})
	if status.Code(err) != codes.Aborted {
		t.Fatalf("Invoke() code = %v, want %v", status.Code(err), codes.Aborted)
	}
}

func TestInvokeDelegatesRuntimeIdentityCheckToIncarnation(t *testing.T) {
	node := &Node{}
	node.active.Store(incarnation.New("RT-1", "dns:///runtime:9090", "eu", nil, incarnation.Dependencies{}, nil))

	_, err := node.invokeThisIncarnation(context.Background(), &nodev1.InternalInvokeRequest{
		Placement: &nodev1.Placement{RuntimeId: "RT-2"},
	})
	if status.Code(err) != codes.Aborted {
		t.Fatalf("Invoke() code = %v, want %v", status.Code(err), codes.Aborted)
	}
}

package node

import (
	"context"
	"net"
	"testing"
	"time"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/grpcidentity"
	"prototype/node/incarnation"
	"prototype/node/incarnation/activation"
	"prototype/node/incarnation/relocationpolicy"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestInvokeRejectsInvalidClientRequest(t *testing.T) {
	node := &Node{clusterID: "eu"}
	tests := []struct {
		name    string
		request *nodev1.InvokeRequest
		message string
	}{
		{name: "absent request", message: "request is absent"},
		{
			name:    "invalid object kind",
			request: &nodev1.InvokeRequest{ObjectKind: "bad_kind", Method: "get"},
			message: "object kind must contain only letters, digits and '-'",
		},
		{
			name:    "invalid method",
			request: &nodev1.InvokeRequest{ObjectKind: "counter", Method: ""},
			message: "object method is required",
		},
		{
			name: "invalid placement hint",
			request: &nodev1.InvokeRequest{
				ObjectKind:             "counter",
				Method:                 "get",
				PlacementHintClusterId: "eu_west",
			},
			message: "cluster ID must contain only letters, digits and '-'",
		},
		{
			name: "invalid request ID",
			request: &nodev1.InvokeRequest{
				ObjectKind: "counter", Method: "get", RequestId: []byte("short"),
			},
			message: "request_id must contain 16 bytes when set",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := node.Invoke(context.Background(), test.request)
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("Invoke() code = %s, want %s", status.Code(err), codes.InvalidArgument)
			}
			if got := status.Convert(err).Message(); got != test.message {
				t.Fatalf("Invoke() message = %q, want %q", got, test.message)
			}
		})
	}
}

func TestInternalInvokeEntersLocalRuntimeWithoutPlacementLookup(t *testing.T) {
	node := &Node{clusterID: "eu"}

	_, err := node.InternalInvoke(context.Background(), &nodev1.InternalInvokeRequest{
		Placement: &nodev1.Placement{ClusterId: "eu", RuntimeId: "RT-1"},
	})
	if status.Code(err) != codes.Aborted {
		t.Fatalf("InternalInvoke() code = %s, want %s", status.Code(err), codes.Aborted)
	}
	if got := status.Convert(err).Message(); got != "runtime has no active incarnation" {
		t.Fatalf("InternalInvoke() message = %q, want local runtime error", got)
	}
}

func TestInvokeNodeUsesMergedInternalInterface(t *testing.T) {
	target := New(
		nil,
		"RT-1",
		"dns:///runtime:9090",
		"eu",
		incarnation.RelocationModePrecopy,
		relocationpolicy.Config{},
		activation.Dependencies{},
		nil,
	)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() error = %v", err)
	}
	serverResult := make(chan error, 1)
	identity := grpcidentity.Node("RT-1")
	server := grpc.NewServer(
		grpc.UnaryInterceptor(grpcidentity.UnaryServerInterceptor(identity)),
		grpc.UnknownServiceHandler(grpcidentity.UnknownServiceHandler(identity)),
	)
	nodev1.RegisterNodeServiceServer(server, target)
	go func() { serverResult <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		<-serverResult
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	request := &nodev1.InternalInvokeRequest{
		Placement: &nodev1.Placement{ClusterId: "eu", RuntimeId: "RT-1"},
	}
	source := New(
		nil,
		"RT-source",
		"dns:///source:9090",
		"eu",
		incarnation.RelocationModePrecopy,
		relocationpolicy.Config{},
		activation.Dependencies{},
		nil,
	)
	t.Cleanup(source.connections.Close)
	_, err = source.invokeOtherNode(ctx, "dns:///"+listener.Addr().String(), request)
	if status.Code(err) != codes.Aborted {
		t.Fatalf("invokeNode() code = %s, want %s", status.Code(err), codes.Aborted)
	}
	if got := status.Convert(err).Message(); got != "runtime has no active incarnation" {
		t.Fatalf("invokeNode() message = %q, want target runtime error", got)
	}
}

func TestForwardingResultMarksTargetDeadlineUnknown(t *testing.T) {
	err := forwardingResult(context.Background(), status.Error(codes.DeadlineExceeded, "target deadline exceeded"))
	if status.Code(err) != codes.Unknown {
		t.Fatalf("forwardingResult() code = %s, want %s", status.Code(err), codes.Unknown)
	}
}

func TestForwardingResultPreservesCallerDeadline(t *testing.T) {
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	cancel()
	err := forwardingResult(ctx, status.Error(codes.Unavailable, "connection lost"))
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("forwardingResult() code = %s, want %s", status.Code(err), codes.DeadlineExceeded)
	}
}

func TestSamePlacementUsesOwnershipIdentity(t *testing.T) {
	placement := &nodev1.Placement{RuntimeId: "RT-1", ObjectEpoch: 7, LeaseId: 11}
	if !samePlacement(placement, &nodev1.Placement{RuntimeId: "RT-1", ObjectEpoch: 7, LeaseId: 11}) {
		t.Fatal("samePlacement() rejected matching ownership")
	}
	if samePlacement(placement, &nodev1.Placement{RuntimeId: "RT-2", ObjectEpoch: 7, LeaseId: 11}) {
		t.Fatal("samePlacement() accepted a different runtime")
	}
	if samePlacement(placement, &nodev1.Placement{RuntimeId: "RT-1", ObjectEpoch: 8, LeaseId: 11}) {
		t.Fatal("samePlacement() accepted a different object epoch")
	}
	if samePlacement(placement, &nodev1.Placement{RuntimeId: "RT-1", ObjectEpoch: 7, LeaseId: 12}) {
		t.Fatal("samePlacement() accepted a different runtime lease")
	}
}

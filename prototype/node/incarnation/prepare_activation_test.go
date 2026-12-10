package incarnation

import (
	"context"
	"net"
	"testing"
	"time"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/grpcidentity"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type prepareActivationServer struct {
	nodev1.UnimplementedNodeServiceServer
	placement chan *nodev1.Placement
}

func (s *prepareActivationServer) InternalPrepareActivation(
	_ context.Context,
	placement *nodev1.Placement,
) (*nodev1.InternalPrepareActivationResponse, error) {
	s.placement <- placement
	return &nodev1.InternalPrepareActivationResponse{}, nil
}

func TestNotifyPrepareActivationSendsCommittedPlacementDirectly(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() error = %v", err)
	}
	target := &prepareActivationServer{placement: make(chan *nodev1.Placement, 1)}
	server := grpc.NewServer(
		grpc.UnaryInterceptor(grpcidentity.UnaryServerInterceptor(grpcidentity.Node("RT-target"))),
	)
	nodev1.RegisterNodeServiceServer(server, target)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	connections := grpcidentity.NewConnectionCache(
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	t.Cleanup(connections.Close)

	placement := &nodev1.Placement{
		RuntimeId: "RT-target", RuntimeAddress: "dns:///" + listener.Addr().String(),
		ClusterId: "us", LeaseId: 20, LeaseTtlSeconds: 15,
		ObjectKind: "counter", ObjectId: 7, ObjectEpoch: 4,
		RecoverySourceObjectEpoch: 3, RecoverySourceClusterId: "eu",
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := (&Incarnation{connections: connections}).notifyPrepareActivation(ctx, placement); err != nil {
		t.Fatalf("notifyPrepareActivation() error = %v", err)
	}
	if got := <-target.placement; !proto.Equal(got, placement) {
		t.Fatalf("notified placement = %v, want %v", got, placement)
	}
}

func TestNotifyPrepareActivationRequiresConnectionCache(t *testing.T) {
	err := (&Incarnation{}).notifyPrepareActivation(context.Background(), &nodev1.Placement{})
	if status.Code(err) != codes.Internal {
		t.Fatalf("notifyPrepareActivation() code = %s, want %s", status.Code(err), codes.Internal)
	}
}

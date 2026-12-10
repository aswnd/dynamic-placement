package grpcidentity

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type blockingHealthServer struct {
	healthpb.UnimplementedHealthServer
	started     chan struct{}
	release     chan struct{}
	releaseOnce sync.Once
}

func (s *blockingHealthServer) Check(
	context.Context,
	*healthpb.HealthCheckRequest,
) (*healthpb.HealthCheckResponse, error) {
	close(s.started)
	<-s.release
	return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
}

func (s *blockingHealthServer) unblock() {
	s.releaseOnce.Do(func() { close(s.release) })
}

func newBlockingHealthConnection(t *testing.T) (*Connection, *blockingHealthServer) {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer(grpc.UnaryInterceptor(UnaryServerInterceptor(Node("RT-1"))))
	service := &blockingHealthServer{started: make(chan struct{}), release: make(chan struct{})}
	healthpb.RegisterHealthServer(server, service)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	connection, err := NewConnection(
		"passthrough:///peer",
		Node("RT-1"),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return listener.Dial()
		}),
	)
	if err != nil {
		t.Fatalf("NewConnection() error = %v", err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	return connection, service
}

func invokeBlockingHealth(t *testing.T, connection *Connection) <-chan error {
	t.Helper()
	result := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := healthpb.NewHealthClient(connection).Check(ctx, &healthpb.HealthCheckRequest{})
		result <- err
	}()
	return result
}

func TestReplaceDoesNotInterruptActiveInvocation(t *testing.T) {
	connection, service := newBlockingHealthConnection(t)
	defer service.unblock()
	result := invokeBlockingHealth(t, connection)
	<-service.started

	stale, err := connection.current()
	if err != nil {
		t.Fatalf("current() error = %v", err)
	}
	if _, err := connection.replace(stale); err != nil {
		t.Fatalf("replace() error = %v", err)
	}
	service.unblock()
	if err := <-result; err != nil {
		t.Fatalf("active invocation interrupted by replace: %v", err)
	}
}

func TestCloseRejectsNewInvocationsAndWaitsForActiveInvocation(t *testing.T) {
	connection, service := newBlockingHealthConnection(t)
	defer service.unblock()
	result := invokeBlockingHealth(t, connection)
	<-service.started

	closed := make(chan struct{})
	go func() {
		_ = connection.Close()
		close(closed)
	}()
	for {
		_, err := connection.current()
		if status.Code(err) == codes.Canceled {
			break
		}
	}
	select {
	case <-closed:
		t.Fatal("Close() returned while an invocation was active")
	default:
	}

	service.unblock()
	if err := <-result; err != nil {
		t.Fatalf("active invocation interrupted by Close: %v", err)
	}
	<-closed
}

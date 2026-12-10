package grpcidentity

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestConnectionCacheReusesIdentityBoundConnection(t *testing.T) {
	cache := NewConnectionCache(grpc.WithTransportCredentials(insecure.NewCredentials()))
	t.Cleanup(cache.Close)

	connection, err := cache.Get("dns:///node:9090", Node("RT-1"))
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	reused, err := cache.Get("dns:///node:9090", Node("RT-1"))
	if err != nil {
		t.Fatalf("Get() reused error = %v", err)
	}
	if reused != connection {
		t.Fatal("Get() did not reuse the connection for the same target identity")
	}

	differentIdentity, err := cache.Get("dns:///node:9090", Node("RT-2"))
	if err != nil {
		t.Fatalf("Get() different identity error = %v", err)
	}
	if differentIdentity == connection {
		t.Fatal("Get() reused a connection bound to a different identity")
	}

	differentTarget, err := cache.Get("dns:///other:9090", Node("RT-1"))
	if err != nil {
		t.Fatalf("Get() different target error = %v", err)
	}
	if differentTarget == connection {
		t.Fatal("Get() reused a connection for a different target")
	}
}

func TestConnectionCacheRejectsGetAfterClose(t *testing.T) {
	cache := NewConnectionCache(grpc.WithTransportCredentials(insecure.NewCredentials()))
	cache.Close()

	_, err := cache.Get("dns:///node:9090", Node("RT-1"))
	if status.Code(err) != codes.Canceled {
		t.Fatalf("Get() code = %s, want %s", status.Code(err), codes.Canceled)
	}
}

func TestConnectionCacheConcurrentGetReusesConnection(t *testing.T) {
	cache := NewConnectionCache(grpc.WithTransportCredentials(insecure.NewCredentials()))
	t.Cleanup(cache.Close)

	const callers = 20
	connections := make(chan *Connection, callers)
	var callersDone sync.WaitGroup
	callersDone.Add(callers)
	for range callers {
		go func() {
			defer callersDone.Done()
			connection, err := cache.Get("dns:///node:9090", Node("RT-1"))
			if err != nil {
				t.Errorf("Get() error = %v", err)
				return
			}
			connections <- connection
		}()
	}
	callersDone.Wait()
	close(connections)

	var first *Connection
	for connection := range connections {
		if first == nil {
			first = connection
		} else if connection != first {
			t.Fatal("concurrent Get() created more than one connection")
		}
	}
}

func TestConnectionCacheReusesTransportAndReconnects(t *testing.T) {
	const identity = "node:RT-1"
	var listener atomic.Pointer[bufconn.Listener]
	var dials atomic.Int32
	startServer := func() (*grpc.Server, *bufconn.Listener) {
		serverListener := bufconn.Listen(1024 * 1024)
		server := grpc.NewServer(grpc.UnaryInterceptor(UnaryServerInterceptor(identity)))
		healthServer := health.NewServer()
		healthServer.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
		healthpb.RegisterHealthServer(server, healthServer)
		go func() { _ = server.Serve(serverListener) }()
		return server, serverListener
	}

	firstServer, firstListener := startServer()
	listener.Store(firstListener)
	cache := NewConnectionCache(
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			dials.Add(1)
			return listener.Load().Dial()
		}),
	)
	t.Cleanup(cache.Close)
	connection, err := cache.Get("passthrough:///peer", identity)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	client := healthpb.NewHealthClient(connection)
	check := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := client.Check(ctx, &healthpb.HealthCheckRequest{}, grpc.WaitForReady(true)); err != nil {
			t.Fatalf("Check() error = %v", err)
		}
	}
	check()
	check()
	if got := dials.Load(); got != 1 {
		t.Fatalf("two RPCs used %d transports, want 1", got)
	}

	secondServer, secondListener := startServer()
	listener.Store(secondListener)
	firstServer.Stop()
	check()
	if got := dials.Load(); got < 2 {
		t.Fatalf("RPC after server restart used %d transports, want at least 2", got)
	}
	secondServer.Stop()
}

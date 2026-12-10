package grpcidentity

import (
	"context"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Connection recreates its gRPC channel and safely retries once when a server
// rejects a request before execution because the resolved endpoint has the
// wrong identity.
type Connection struct {
	target   string
	identity string
	options  []grpc.DialOption

	mutex      sync.Mutex
	connection *grpc.ClientConn
	retired    []*grpc.ClientConn
	active     sync.WaitGroup
	closeDone  chan struct{}
	closed     bool
}

func NewConnection(target string, identity string, options ...grpc.DialOption) (*Connection, error) {
	connection, err := grpc.NewClient(target, options...)
	if err != nil {
		return nil, err
	}
	return &Connection{
		target:     target,
		identity:   identity,
		options:    options,
		connection: connection,
		closeDone:  make(chan struct{}),
	}, nil
}

func (c *Connection) Invoke(
	ctx context.Context,
	method string,
	args any,
	reply any,
	options ...grpc.CallOption,
) error {
	ctx = metadata.AppendToOutgoingContext(ctx, targetIdentityKey, c.identity)
	connection, err := c.beginInvoke()
	if err != nil {
		return err
	}
	defer c.active.Done()
	if err := connection.Invoke(ctx, method, args, reply, options...); !IsMismatch(err) {
		return err
	}
	connection, err = c.replace(connection)
	if err != nil {
		return err
	}
	return connection.Invoke(ctx, method, args, reply, options...)
}

func (c *Connection) NewStream(
	ctx context.Context,
	description *grpc.StreamDesc,
	method string,
	options ...grpc.CallOption,
) (grpc.ClientStream, error) {
	ctx = metadata.AppendToOutgoingContext(ctx, targetIdentityKey, c.identity)
	connection, err := c.current()
	if err != nil {
		return nil, err
	}
	return connection.NewStream(ctx, description, method, options...)
}

func (c *Connection) beginInvoke() (*grpc.ClientConn, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.closed {
		return nil, status.Error(codes.Canceled, "gRPC connection is closed")
	}
	c.active.Add(1)
	return c.connection, nil
}

func (c *Connection) current() (*grpc.ClientConn, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.closed {
		return nil, status.Error(codes.Canceled, "gRPC connection is closed")
	}
	return c.connection, nil
}

func (c *Connection) replace(stale *grpc.ClientConn) (*grpc.ClientConn, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.closed {
		return nil, status.Error(codes.Canceled, "gRPC connection is closed")
	}
	if c.connection != stale {
		return c.connection, nil
	}
	replacement, err := grpc.NewClient(c.target, c.options...)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "recreate gRPC connection")
	}
	c.connection = replacement
	// Existing RPCs may still be using stale. Keep it alive until this
	// identity-bound connection is closed rather than interrupting them.
	c.retired = append(c.retired, stale)
	return replacement, nil
}

func (c *Connection) Close() error {
	connections, started, done := c.startClose()
	if !started {
		<-done
		return nil
	}
	c.finishClose(connections)
	return nil
}

func (c *Connection) startClose() ([]*grpc.ClientConn, bool, <-chan struct{}) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.closed {
		return nil, false, c.closeDone
	}
	c.closed = true
	connections := append(c.retired, c.connection)
	return connections, true, c.closeDone
}

func (c *Connection) finishClose(connections []*grpc.ClientConn) {
	c.active.Wait()
	for _, connection := range connections {
		_ = connection.Close()
	}
	close(c.closeDone)
}

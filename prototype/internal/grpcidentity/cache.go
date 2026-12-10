package grpcidentity

import (
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type connectionKey struct {
	target   string
	identity string
}

// ConnectionCache lazily creates and reuses identity-bound gRPC connections.
type ConnectionCache struct {
	mutex       sync.Mutex
	options     []grpc.DialOption
	connections map[connectionKey]*Connection
	closed      bool
}

func NewConnectionCache(options ...grpc.DialOption) *ConnectionCache {
	return &ConnectionCache{
		options:     options,
		connections: make(map[connectionKey]*Connection),
	}
}

func (c *ConnectionCache) Get(target string, identity string) (*Connection, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.closed {
		return nil, status.Error(codes.Canceled, "gRPC connection cache is closed")
	}

	key := connectionKey{target: target, identity: identity}
	if connection := c.connections[key]; connection != nil {
		return connection, nil
	}
	connection, err := NewConnection(target, identity, c.options...)
	if err != nil {
		return nil, err
	}
	c.connections[key] = connection
	return connection, nil
}

func (c *ConnectionCache) Close() {
	c.mutex.Lock()
	if c.closed {
		c.mutex.Unlock()
		return
	}
	c.closed = true
	connections := c.connections
	c.connections = nil
	c.mutex.Unlock()

	type closeState struct {
		connection  *Connection
		connections []*grpc.ClientConn
		started     bool
		done        <-chan struct{}
	}
	states := make([]closeState, 0, len(connections))
	for _, connection := range connections {
		underlying, started, done := connection.startClose()
		states = append(states, closeState{
			connection:  connection,
			connections: underlying,
			started:     started,
			done:        done,
		})
	}
	for _, state := range states {
		if state.started {
			state.connection.finishClose(state.connections)
		} else {
			<-state.done
		}
	}
}

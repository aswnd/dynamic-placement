// Package rpctrace provides opt-in diagnostic RPC boundary events.
package rpctrace

import (
	"context"
	"encoding/hex"
	"os"
	"sync"
	"time"

	"prototype/internal/eventlog"

	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

type key struct{}
type call struct {
	mu     sync.Mutex
	id     string
	method string
}
type Handler struct{}

func Enabled() bool { return os.Getenv("RECOVERY_TRACE") == "1" }
func (Handler) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	if !Enabled() {
		return ctx
	}
	return context.WithValue(ctx, key{}, &call{method: info.FullMethodName})
}
func (Handler) HandleRPC(ctx context.Context, s stats.RPCStats) {
	if !Enabled() {
		return
	}
	c, ok := ctx.Value(key{}).(*call)
	if !ok {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	phase := ""
	attrs := []any{}
	switch v := s.(type) {
	case *stats.InPayload:
		if r, ok := v.Payload.(interface{ GetRequestId() []byte }); ok {
			c.id = hex.EncodeToString(r.GetRequestId())
		}
		phase = "received"
	case *stats.OutPayload:
		// OutPayload is a gRPC transport event, not proof of peer receipt.
		phase = "payload_sent"
		attrs = append(attrs, "wire_length", v.WireLength)
	case *stats.End:
		phase = "rpc_end"
		attrs = append(attrs, "grpc_status", status.Code(v.Error).String())
	}
	if phase != "" {
		eventlog.Emit("rpc_transport", append([]any{"request_id", c.id, "rpc_method", c.method, "phase", phase}, attrs...)...)
	}
}
func (Handler) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (Handler) HandleConn(context.Context, stats.ConnStats)                       {}
func Unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if !Enabled() {
		return handler(ctx, req)
	}
	id := ""
	if r, ok := req.(interface{ GetRequestId() []byte }); ok {
		id = hex.EncodeToString(r.GetRequestId())
	}
	started := time.Now()
	eventlog.Emit("rpc_handler", "request_id", id, "rpc_method", info.FullMethod, "phase", "start")
	response, err := handler(ctx, req)
	eventlog.Emit("rpc_handler", "request_id", id, "rpc_method", info.FullMethod, "phase", "end", "duration_ns", time.Since(started).Nanoseconds(), "grpc_status", status.Code(err).String())
	return response, err
}

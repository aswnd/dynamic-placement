package rpctrace

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	nodev1 "prototype/api/node/v1"
)

func TestCorrelatesTransportAndHandlerWithoutChangingResult(t *testing.T) {
	t.Setenv("RECOVERY_TRACE", "1")
	var output bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	defer slog.SetDefault(previous)
	h := Handler{}
	ctx := h.TagRPC(context.Background(), &stats.RPCTagInfo{FullMethodName: "/Invoke"})
	request := &nodev1.InvokeRequest{RequestId: []byte("0123456789abcdef")}
	h.HandleRPC(ctx, &stats.InPayload{Payload: request})
	want := status.Error(codes.DeadlineExceeded, "expired")
	response, err := Unary(ctx, request, &grpc.UnaryServerInfo{FullMethod: "/Invoke"}, func(context.Context, any) (any, error) { return nil, want })
	if response != nil || err != want {
		t.Fatalf("handler result changed: %v %v", response, err)
	}
	h.HandleRPC(ctx, &stats.OutPayload{WireLength: 12})
	h.HandleRPC(ctx, &stats.End{Error: want})
	lines := strings.Split(strings.TrimSpace(output.String()), "\n")
	if len(lines) != 5 {
		t.Fatalf("events: %s", output.String())
	}
	for _, line := range lines {
		var event map[string]any
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			t.Fatal(err)
		}
		if event["request_id"] != "30313233343536373839616263646566" {
			t.Fatalf("missing request correlation: %s", line)
		}
	}
}

func TestDisabledDoesNotLog(t *testing.T) {
	t.Setenv("RECOVERY_TRACE", "")
	var output bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	defer slog.SetDefault(previous)
	h := Handler{}
	ctx := h.TagRPC(context.Background(), &stats.RPCTagInfo{})
	h.HandleRPC(ctx, &stats.InPayload{})
	_, err := Unary(ctx, nil, &grpc.UnaryServerInfo{}, func(context.Context, any) (any, error) { return nil, nil })
	if err != nil || output.Len() != 0 {
		t.Fatalf("disabled tracing produced output: %s", output.String())
	}
}

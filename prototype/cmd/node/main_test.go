package main

import (
	"context"
	"testing"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/grpcidentity"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestParseArgsMovementPricing(t *testing.T) {
	base := []string{
		"--runtime-id=RT-EU-1", "--cluster-id=eu",
		"--placement-policy=proactive", "--forecast-url=http://forecast:8080",
		"--cluster-database-urls=eu=postgres://localhost/prototype",
		"--object-store-access-key=test", "--object-store-secret-key=test",
	}
	for _, policy := range []string{"reactive", "proactive"} {
		for _, pricing := range []string{"free", "demand-weighted"} {
			options := append(append([]string{}, base...), "--placement-policy="+policy, "--movement-pricing="+pricing)
			args, err := parseArgs(options)
			if err != nil || string(args.MovementPricing) != pricing {
				t.Errorf("parseArgs(%s, %s) = (%q, %v)", policy, pricing, args.MovementPricing, err)
			}
		}
	}
	for _, option := range []string{"--movement-pricing=fixed", "--movement-pricing=other", "--proactive-fixed-penalty=35.5"} {
		if _, err := parseArgs(append(append([]string{}, base...), option)); err == nil {
			t.Errorf("parseArgs accepted legacy or unknown option %s", option)
		}
	}
}

func TestNodeUnaryServerInterceptorAllowsClientInvokeWithoutIdentity(t *testing.T) {
	interceptor := nodeUnaryServerInterceptor(grpcidentity.Node("RT-1"))
	info := &grpc.UnaryServerInfo{FullMethod: nodev1.NodeService_Invoke_FullMethodName}
	called := false

	response, err := interceptor(context.Background(), "request", info, func(context.Context, any) (any, error) {
		called = true
		return "response", nil
	})
	if err != nil {
		t.Fatalf("interceptor() error = %v", err)
	}
	if !called || response != "response" {
		t.Fatalf("interceptor() = (%v, called %t), want (response, called true)", response, called)
	}
}

func TestNodeUnaryServerInterceptorRequiresIdentityForInternalRelocate(t *testing.T) {
	interceptor := nodeUnaryServerInterceptor(grpcidentity.Node("RT-1"))
	info := &grpc.UnaryServerInfo{FullMethod: nodev1.NodeService_InternalRelocate_FullMethodName}

	_, err := interceptor(context.Background(), "request", info, func(context.Context, any) (any, error) {
		t.Fatal("handler was called without the node identity")
		return nil, nil
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("interceptor() code = %s, want %s", status.Code(err), codes.FailedPrecondition)
	}
}

func TestNodeUnaryServerInterceptorRequiresIdentityForInternalInvoke(t *testing.T) {
	interceptor := nodeUnaryServerInterceptor(grpcidentity.Node("RT-1"))
	info := &grpc.UnaryServerInfo{FullMethod: nodev1.NodeService_InternalInvoke_FullMethodName}

	_, err := interceptor(context.Background(), "request", info, func(context.Context, any) (any, error) {
		t.Fatal("handler was called without the node identity")
		return nil, nil
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("interceptor() code = %s, want %s", status.Code(err), codes.FailedPrecondition)
	}
}

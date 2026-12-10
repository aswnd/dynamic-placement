package grpcidentity

import (
	"context"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	targetIdentityKey = "prototype-target-identity"
	errorReason       = "ENDPOINT_IDENTITY_MISMATCH"
	errorDomain       = "prototype.grpc"
)

func UnaryServerInterceptor(identity string) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		request any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		if !hasExpectedIdentity(ctx, identity) {
			return nil, identityMismatch(identity)
		}
		return handler(ctx, request)
	}
}

func StreamServerInterceptor(identity string) grpc.StreamServerInterceptor {
	return func(
		server any,
		stream grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {
		if !hasExpectedIdentity(stream.Context(), identity) {
			return identityMismatch(identity)
		}
		return handler(server, stream)
	}
}

func UnknownServiceHandler(identity string) grpc.StreamHandler {
	return func(any, grpc.ServerStream) error {
		return identityMismatch(identity)
	}
}

func hasExpectedIdentity(ctx context.Context, identity string) bool {
	values := metadata.ValueFromIncomingContext(ctx, targetIdentityKey)
	return len(values) == 1 && values[0] == identity
}

func identityMismatch(actualIdentity string) error {
	result, err := status.New(codes.FailedPrecondition, "gRPC endpoint identity mismatch").WithDetails(
		&errdetails.ErrorInfo{
			Reason: errorReason,
			Domain: errorDomain,
			Metadata: map[string]string{
				"actual_identity": actualIdentity,
			},
		},
	)
	if err != nil {
		return status.Error(codes.FailedPrecondition, "gRPC endpoint identity mismatch")
	}
	return result.Err()
}

func IsMismatch(err error) bool {
	for _, detail := range status.Convert(err).Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if ok && info.GetReason() == errorReason && info.GetDomain() == errorDomain {
			return true
		}
	}
	return false
}

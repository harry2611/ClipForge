// Package grpcx holds gRPC client helpers.
package grpcx

import (
	"context"
	"time"

	"google.golang.org/grpc"
)

// UnaryTimeout caps each call at d; a shorter deadline on the context wins.
// Without it, calls to a host that is down wait for the whole request deadline
// while gRPC tries to connect.
func UnaryTimeout(d time.Duration) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ctx, cancel := context.WithTimeout(ctx, d)
		defer cancel()
		return invoke(ctx, method, req, reply, cc, opts...)
	}
}

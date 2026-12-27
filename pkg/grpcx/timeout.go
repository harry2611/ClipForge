// Package grpcx holds gRPC client helpers.
package grpcx

import (
	"context"
	"time"

	"google.golang.org/grpc"
)

// UnaryTimeout caps each call at d, or at slow[method] for methods known to
// take longer. A shorter deadline on the context wins.
// Without it, calls to a host that is down wait for the whole request deadline
// while gRPC tries to connect.
func UnaryTimeout(d time.Duration, slow map[string]time.Duration) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		limit := d
		if l, ok := slow[method]; ok {
			limit = l
		}
		ctx, cancel := context.WithTimeout(ctx, limit)
		defer cancel()
		return invoke(ctx, method, req, reply, cc, opts...)
	}
}

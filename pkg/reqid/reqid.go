// Package reqid carries a request ID through contexts and across gRPC calls.
package reqid

import (
	"context"
	"crypto/rand"
	"regexp"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

const (
	Header      = "X-Request-ID"
	metadataKey = "x-request-id"
)

type ctxKey struct{}

var valid = regexp.MustCompile(`^[A-Za-z0-9_-]{8,64}$`)

// Ensure returns id if it is safe to log, or a new random ID otherwise.
func Ensure(id string) string {
	if valid.MatchString(id) {
		return id
	}
	return rand.Text()
}

func With(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, ctxKey{}, id)
}

func From(ctx context.Context) string {
	id, _ := ctx.Value(ctxKey{}).(string)
	return id
}

// UnaryClient forwards the context's request ID to the called service.
func UnaryClient(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	if id := From(ctx); id != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, metadataKey, id)
	}
	return invoke(ctx, method, req, reply, cc, opts...)
}

// UnaryServer restores the caller's request ID, or creates one.
func UnaryServer(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	var id string
	if v := metadata.ValueFromIncomingContext(ctx, metadataKey); len(v) > 0 {
		id = v[0]
	}
	return h(With(ctx, Ensure(id)), req)
}

// Package grpcx sets up gRPC clients and servers the same way in every service.
package grpcx

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc/filters"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	"github.com/harry2611/clipforge/pkg/logging"
	"github.com/harry2611/clipforge/pkg/reqid"
)

var buckets = []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}

var (
	serverSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "rpc_server_duration_seconds", Help: "Time to answer RPCs.", Buckets: buckets,
	}, []string{"method", "code"})
	clientSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "rpc_client_duration_seconds", Help: "Time RPCs took for the caller, including refused ones.", Buckets: buckets,
	}, []string{"method", "code"})
)

// Dial connects to another service. Calls are limited to timeout, or to
// slow[method], and go through a circuit breaker. Connections are plaintext,
// which is acceptable only on the private service network.
func Dial(addr string, timeout time.Duration, slow map[string]time.Duration) (*grpc.ClientConn, error) {
	return grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
		// The default sends everything to the first address found.
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig": [{"round_robin": {}}]}`),
		// Outermost first: the breaker must see the timeouts.
		grpc.WithChainUnaryInterceptor(reqid.UnaryClient, measureClient, CircuitBreaker(defaultBreaker), UnaryTimeout(timeout, slow)),
	)
}

// Serve listens on addr until ctx is done, then lets running calls finish for
// up to grace. It also answers gRPC health checks.
func Serve(ctx context.Context, log *slog.Logger, addr string, grace time.Duration, register func(*grpc.Server)) error {
	srv := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler(otelgrpc.WithFilter(filters.Not(filters.HealthCheck())))),
		grpc.ChainUnaryInterceptor(reqid.UnaryServer, measureServer, logging.UnaryServer(log)),
		// Clients look addresses up again when they reconnect, so this is how
		// they find new replicas.
		grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionAge: 2 * time.Minute, MaxConnectionAgeGrace: 30 * time.Second}),
	)
	register(srv)
	hs := health.NewServer()
	healthv1.RegisterHealthServer(srv, hs)
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(lis) }()
	log.Info("listening", "addr", addr)

	select {
	case err := <-serveErr:
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down")
	hs.Shutdown()
	force := time.AfterFunc(grace, srv.Stop)
	defer force.Stop()
	srv.GracefulStop()
	return nil
}

func measureServer(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	start := time.Now()
	resp, err := h(ctx, req)
	serverSeconds.WithLabelValues(info.FullMethod, status.Code(err).String()).Observe(time.Since(start).Seconds())
	return resp, err
}

func measureClient(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	start := time.Now()
	err := invoke(ctx, method, req, reply, cc, opts...)
	clientSeconds.WithLabelValues(method, status.Code(err).String()).Observe(time.Since(start).Seconds())
	return err
}

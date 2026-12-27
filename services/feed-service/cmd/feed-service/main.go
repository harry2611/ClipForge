package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
	feedv1 "github.com/harry2611/clipforge/gen/feed/v1"
	"github.com/harry2611/clipforge/pkg/config"
	"github.com/harry2611/clipforge/pkg/grpcx"
	"github.com/harry2611/clipforge/pkg/kafka"
	"github.com/harry2611/clipforge/pkg/logging"
	"github.com/harry2611/clipforge/pkg/reqid"
	"github.com/harry2611/clipforge/services/feed-service/internal/feed"
)

func main() {
	log := logging.New("feed-service")
	if err := run(log); err != nil {
		log.Error("exiting", "error", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var cfg config.Loader
	redisURL := cfg.Required("REDIS_URL")
	brokers := cfg.Required("KAFKA_BROKERS")
	createTopics := cfg.Bool("KAFKA_CREATE_TOPICS", false)
	addr := cfg.String("GRPC_ADDR", ":9090")
	clipAddr := cfg.String("CLIP_SERVICE_ADDR", "localhost:9090")
	rpcTimeout := cfg.Duration("RPC_TIMEOUT", 1500*time.Millisecond) // under the gateway's 2s
	halfLife := cfg.Duration("TRENDING_HALF_LIFE", 6*time.Hour)
	grace := cfg.Duration("SHUTDOWN_TIMEOUT", 15*time.Second)
	if err := cfg.Err(); err != nil {
		return err
	}

	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		return fmt.Errorf("REDIS_URL: %w", err)
	}
	rdb := redis.NewClient(opts)
	defer rdb.Close() //nolint:errcheck // process is exiting
	if err := rdb.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("ping redis: %w", err)
	}
	if createTopics {
		if err := kafka.EnsureTopics(ctx, brokers, kafka.TopicClipChanged, kafka.TopicViewRecorded); err != nil {
			return err
		}
	}
	producer, err := kafka.NewClient(brokers)
	if err != nil {
		return err
	}
	defer producer.Close()
	changes, err := kafka.NewConsumer(brokers, "feed-clips", kafka.TopicClipChanged)
	if err != nil {
		return err
	}
	defer changes.Close()
	views, err := kafka.NewConsumer(brokers, "feed-views", kafka.TopicViewRecorded)
	if err != nil {
		return err
	}
	defer views.Close()
	conn, err := grpc.NewClient(clipAddr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(reqid.UnaryClient, grpcx.UnaryTimeout(rpcTimeout, nil)))
	if err != nil {
		return fmt.Errorf("clip-service client: %w", err)
	}
	defer conn.Close() //nolint:errcheck // process is exiting

	feeds := &feed.Server{
		Index:     &feed.Index{Redis: rdb, HalfLife: halfLife},
		Cache:     &feed.Cache{Redis: rdb, Clips: clipv1.NewClipServiceClient(conn), Log: log},
		Publisher: kafka.Publisher{Client: producer}, Log: log,
	}
	var bg sync.WaitGroup
	bg.Go(func() { kafka.Consume(ctx, changes, log, feeds.ApplyClipChanged) })
	bg.Go(func() { kafka.Consume(ctx, views, log, feeds.ApplyView) })
	defer bg.Wait() // before the clients close
	defer stop()

	srv := grpc.NewServer(grpc.ChainUnaryInterceptor(reqid.UnaryServer, logging.UnaryServer(log)))
	feedv1.RegisterFeedServiceServer(srv, feeds)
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

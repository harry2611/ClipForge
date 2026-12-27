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

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
	uploadv1 "github.com/harry2611/clipforge/gen/upload/v1"
	"github.com/harry2611/clipforge/pkg/config"
	"github.com/harry2611/clipforge/pkg/grpcx"
	"github.com/harry2611/clipforge/pkg/kafka"
	"github.com/harry2611/clipforge/pkg/logging"
	"github.com/harry2611/clipforge/pkg/outbox"
	"github.com/harry2611/clipforge/pkg/pg"
	"github.com/harry2611/clipforge/pkg/reqid"
	"github.com/harry2611/clipforge/services/clip-service/internal/clip"
	"github.com/harry2611/clipforge/services/clip-service/internal/store"
)

func main() {
	log := logging.New("clip-service")
	if err := run(log); err != nil {
		log.Error("exiting", "error", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var cfg config.Loader
	dbURL := cfg.Required("DATABASE_URL")
	addr := cfg.String("GRPC_ADDR", ":9090")
	uploadAddr := cfg.String("UPLOAD_SERVICE_ADDR", "localhost:9091")
	rpcTimeout := cfg.Duration("RPC_TIMEOUT", 1500*time.Millisecond) // under the gateway's 2s
	brokers := cfg.Required("KAFKA_BROKERS")
	createTopics := cfg.Bool("KAFKA_CREATE_TOPICS", false)
	grace := cfg.Duration("SHUTDOWN_TIMEOUT", 15*time.Second)
	if err := cfg.Err(); err != nil {
		return err
	}

	if err := pg.Migrate(ctx, dbURL, store.Migrations); err != nil {
		return err
	}
	pool, err := pg.Connect(ctx, dbURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	uploadConn, err := grpc.NewClient(uploadAddr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(reqid.UnaryClient, grpcx.UnaryTimeout(rpcTimeout, nil)))
	if err != nil {
		return fmt.Errorf("upload-service client: %w", err)
	}
	defer uploadConn.Close() //nolint:errcheck // process is exiting

	if createTopics {
		if err := kafka.EnsureTopics(ctx, brokers, kafka.TopicClipRequested, kafka.TopicClipStatus, kafka.TopicClipChanged); err != nil {
			return err
		}
	}
	producer, err := kafka.NewClient(brokers)
	if err != nil {
		return err
	}
	defer producer.Close()
	consumer, err := kafka.NewConsumer(brokers, "clip-service", kafka.TopicClipStatus)
	if err != nil {
		return err
	}
	defer consumer.Close()
	relay := &outbox.Relay{Pool: pool, Publisher: kafka.Publisher{Client: producer}, Log: log, BatchSize: 100, Interval: 250 * time.Millisecond}
	clips := clip.NewServer(pool, uploadv1.NewUploadServiceClient(uploadConn), log)

	var bg sync.WaitGroup
	bg.Go(func() { _ = relay.Run(ctx) })
	bg.Go(func() { kafka.Consume(ctx, consumer, log, clips.ApplyStatus) })
	defer bg.Wait() // before the clients and pool close
	defer stop()

	srv := grpc.NewServer(grpc.ChainUnaryInterceptor(reqid.UnaryServer, logging.UnaryServer(log)))
	clipv1.RegisterClipServiceServer(srv, clips)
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

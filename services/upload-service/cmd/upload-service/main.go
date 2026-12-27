package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"

	uploadv1 "github.com/harry2611/clipforge/gen/upload/v1"
	"github.com/harry2611/clipforge/pkg/config"
	"github.com/harry2611/clipforge/pkg/grpcx"
	"github.com/harry2611/clipforge/pkg/kafka"
	"github.com/harry2611/clipforge/pkg/logging"
	"github.com/harry2611/clipforge/pkg/outbox"
	"github.com/harry2611/clipforge/pkg/pg"
	"github.com/harry2611/clipforge/pkg/telemetry"
	"github.com/harry2611/clipforge/services/upload-service/internal/blob"
	"github.com/harry2611/clipforge/services/upload-service/internal/store"
	"github.com/harry2611/clipforge/services/upload-service/internal/upload"
)

func main() {
	log := logging.New("upload-service")
	if err := run(log); err != nil {
		log.Error("exiting", "error", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var cfg config.Loader
	metricsAddr := cfg.String("METRICS_ADDR", ":9100")
	dbURL := cfg.Required("DATABASE_URL")
	bucket := cfg.Required("S3_BUCKET")
	endpoint := cfg.String("S3_ENDPOINT", "")
	publicEndpoint := cfg.String("S3_PUBLIC_ENDPOINT", endpoint)
	createBucket := cfg.Bool("S3_CREATE_BUCKET", false)
	addr := cfg.String("GRPC_ADDR", ":9090")
	brokers := cfg.Required("KAFKA_BROKERS")
	createTopics := cfg.Bool("KAFKA_CREATE_TOPICS", false)
	sweepEvery := cfg.Duration("JANITOR_INTERVAL", 5*time.Minute)
	grace := cfg.Duration("SHUTDOWN_TIMEOUT", 15*time.Second)
	if err := cfg.Err(); err != nil {
		return err
	}
	stopTelemetry, err := telemetry.Start(ctx, "upload-service", metricsAddr, log)
	if err != nil {
		return err
	}
	defer stopTelemetry()

	blobs, err := blob.New(ctx, bucket, endpoint, publicEndpoint)
	if err != nil {
		return err
	}
	if createBucket {
		if err := blobs.EnsureBucket(ctx); err != nil {
			return fmt.Errorf("create bucket: %w", err)
		}
	}
	if err := pg.Migrate(ctx, dbURL, store.Migrations); err != nil {
		return err
	}
	pool, err := pg.Connect(ctx, dbURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	prometheus.MustRegister(outbox.NewGauges(pool))

	if createTopics {
		if err := kafka.EnsureTopics(ctx, brokers, kafka.TopicUploadCompleted); err != nil {
			return err
		}
	}
	producer, err := kafka.NewClient(brokers)
	if err != nil {
		return err
	}
	defer producer.Close()
	relay := &outbox.Relay{Pool: pool, Publisher: kafka.Publisher{Client: producer}, Log: log, BatchSize: 100, Interval: 250 * time.Millisecond}

	uploads := upload.NewServer(pool, blobs, outbox.Enqueue, log)

	var bg sync.WaitGroup
	bg.Go(func() { uploads.RunJanitor(ctx, sweepEvery) })
	bg.Go(func() { _ = relay.Run(ctx) })
	defer bg.Wait() // before the pool closes
	defer stop()

	return grpcx.Serve(ctx, log, addr, grace, func(s *grpc.Server) { uploadv1.RegisterUploadServiceServer(s, uploads) })
}

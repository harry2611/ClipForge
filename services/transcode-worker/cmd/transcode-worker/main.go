package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/harry2611/clipforge/pkg/config"
	"github.com/harry2611/clipforge/pkg/kafka"
	"github.com/harry2611/clipforge/pkg/logging"
	"github.com/harry2611/clipforge/pkg/outbox"
	"github.com/harry2611/clipforge/pkg/pg"
	"github.com/harry2611/clipforge/pkg/s3x"
	"github.com/harry2611/clipforge/pkg/telemetry"
	"github.com/harry2611/clipforge/services/transcode-worker/internal/jobs"
	"github.com/harry2611/clipforge/services/transcode-worker/internal/runner"
	"github.com/harry2611/clipforge/services/transcode-worker/internal/transcode"
)

func main() {
	log := logging.New("transcode-worker")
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
	brokers := cfg.Required("KAFKA_BROKERS")
	createTopics := cfg.Bool("KAFKA_CREATE_TOPICS", false)
	bucket := cfg.Required("S3_BUCKET")
	endpoint := cfg.String("S3_ENDPOINT", "")
	healthAddr := cfg.String("HEALTH_ADDR", ":8081")
	concurrency := cfg.Int("WORKER_CONCURRENCY", 2)
	maxAttempts := cfg.Int("MAX_ATTEMPTS", 5)
	lease := cfg.Duration("LEASE_DURATION", 30*time.Second)
	jobTimeout := cfg.Duration("JOB_TIMEOUT", 10*time.Minute)
	grace := cfg.Duration("SHUTDOWN_TIMEOUT", 90*time.Second)
	if err := cfg.Err(); err != nil {
		return err
	}
	stopTelemetry, err := telemetry.Start(ctx, "transcode-worker", metricsAddr, log)
	if err != nil {
		return err
	}
	defer stopTelemetry()

	host, err := os.Hostname()
	if err != nil {
		return err
	}

	if err := pg.Migrate(ctx, dbURL, jobs.Migrations); err != nil {
		return err
	}
	pool, err := pg.Connect(ctx, dbURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	prometheus.MustRegister(outbox.NewGauges(pool), jobs.NewGauges(pool))
	s3Client, err := s3x.NewClient(ctx, endpoint)
	if err != nil {
		return err
	}
	if createTopics {
		if err := kafka.EnsureTopics(ctx, brokers, kafka.TopicClipRequested, kafka.TopicClipStatus); err != nil {
			return err
		}
	}
	producer, err := kafka.NewClient(brokers)
	if err != nil {
		return err
	}
	defer producer.Close()
	consumer, err := kafka.NewConsumer(brokers, "transcode-worker", kafka.TopicClipRequested)
	if err != nil {
		return err
	}
	defer consumer.Close()

	store := &jobs.Store{
		Pool: pool, WorkerID: host, LeaseFor: lease, MaxAttempts: maxAttempts,
		BackoffBase: 2 * time.Second, BackoffMax: 2 * time.Minute,
	}
	relay := &outbox.Relay{Pool: pool, Publisher: kafka.Publisher{Client: producer}, Log: log, BatchSize: 100, Interval: 250 * time.Millisecond}
	jobRunner := &runner.Runner{
		Queue: store, Worker: transcode.New(s3Client, bucket), Log: log, Concurrency: concurrency,
		LeaseFor: lease, Poll: time.Second, JobTimeout: jobTimeout, Grace: grace,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(http.ResponseWriter, *http.Request) {})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		pctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := pool.Ping(pctx); err != nil {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
		}
	})
	health := &http.Server{Addr: healthAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	healthErr := make(chan error, 1)
	go func() {
		if err := health.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			healthErr <- fmt.Errorf("health server: %w", err)
			stop()
		}
	}()
	defer health.Close() //nolint:errcheck // process is exiting

	// The relay outlives the jobs, so results that arrive during shutdown can
	// still be announced. Anything it misses waits in the outbox.
	relayCtx, stopRelay := context.WithCancel(context.WithoutCancel(ctx))
	var bg sync.WaitGroup
	bg.Go(func() { _ = relay.Run(relayCtx) })
	bg.Go(func() { kafka.Consume(ctx, consumer, log, store.Add) })
	log.Info("working", "worker_id", host, "concurrency", concurrency)
	jobRunner.Run(ctx) // returns once running jobs have finished

	stopRelay()
	bg.Wait()
	log.Info("stopped")
	select {
	case err := <-healthErr:
		return err
	default:
		return nil
	}
}

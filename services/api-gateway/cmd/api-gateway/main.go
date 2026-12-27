package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
	feedv1 "github.com/harry2611/clipforge/gen/feed/v1"
	uploadv1 "github.com/harry2611/clipforge/gen/upload/v1"
	"github.com/harry2611/clipforge/pkg/config"
	"github.com/harry2611/clipforge/pkg/grpcx"
	"github.com/harry2611/clipforge/pkg/kafka"
	"github.com/harry2611/clipforge/pkg/logging"
	"github.com/harry2611/clipforge/pkg/pg"
	"github.com/harry2611/clipforge/pkg/ratelimit"
	"github.com/harry2611/clipforge/pkg/telemetry"
	"github.com/harry2611/clipforge/services/api-gateway/internal/api"
	"github.com/harry2611/clipforge/services/api-gateway/internal/auth"
	"github.com/harry2611/clipforge/services/api-gateway/internal/live"
	"github.com/harry2611/clipforge/services/api-gateway/internal/store"
)

// completeTimeout stays under the gateway's 10-second request limit. Clients
// can retry a timeout, because completing is idempotent.
const completeTimeout = 9 * time.Second

func main() {
	log := logging.New("api-gateway")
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
	secret := cfg.Required("JWT_SECRET")
	addr := cfg.String("HTTP_ADDR", ":8080")
	clipAddr := cfg.String("CLIP_SERVICE_ADDR", "localhost:9090")
	uploadAddr := cfg.String("UPLOAD_SERVICE_ADDR", "localhost:9091")
	feedAddr := cfg.String("FEED_SERVICE_ADDR", "localhost:9092")
	brokers := cfg.Required("KAFKA_BROKERS")
	redisURL := cfg.Required("REDIS_URL")
	clientIPHeader := cfg.String("CLIENT_IP_HEADER", "")
	mediaURL := cfg.Required("MEDIA_BASE_URL")
	accessTTL := cfg.Duration("ACCESS_TOKEN_TTL", 15*time.Minute)
	refreshTTL := cfg.Duration("REFRESH_TOKEN_TTL", 30*24*time.Hour)
	rpcTimeout := cfg.Duration("RPC_TIMEOUT", 2*time.Second)
	secureCookie := cfg.Bool("SECURE_COOKIE", true)
	grace := cfg.Duration("SHUTDOWN_TIMEOUT", 15*time.Second)
	if err := cfg.Err(); err != nil {
		return err
	}
	stopTelemetry, err := telemetry.Start(ctx, "api-gateway", metricsAddr, log)
	if err != nil {
		return err
	}
	defer stopTelemetry()

	signer, err := auth.NewSigner(secret, accessTTL)
	if err != nil {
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
	authSvc, err := auth.NewService(ctx, pool, signer, refreshTTL)
	if err != nil {
		return err
	}

	redisOpts, err := redis.ParseURL(redisURL)
	if err != nil {
		return fmt.Errorf("REDIS_URL: %w", err)
	}
	rdb := redis.NewClient(redisOpts) // connects on first use; the limiter copes if it cannot
	defer rdb.Close()                 //nolint:errcheck // process is exiting

	clipConn, err := grpcx.Dial(clipAddr, rpcTimeout, nil)
	if err != nil {
		return fmt.Errorf("clip-service client: %w", err)
	}
	defer clipConn.Close() //nolint:errcheck // process is exiting
	uploadConn, err := grpcx.Dial(uploadAddr, rpcTimeout, map[string]time.Duration{
		// Storage may take seconds to join the parts of a large file.
		uploadv1.UploadService_CompleteUpload_FullMethodName: completeTimeout,
	})
	if err != nil {
		return fmt.Errorf("upload-service client: %w", err)
	}
	defer uploadConn.Close() //nolint:errcheck // process is exiting

	feedConn, err := grpcx.Dial(feedAddr, rpcTimeout, nil)
	if err != nil {
		return fmt.Errorf("feed-service client: %w", err)
	}
	defer feedConn.Close() //nolint:errcheck // process is exiting

	tailer, err := kafka.NewTailer(brokers, kafka.TopicClipChanged)
	if err != nil {
		return err
	}
	defer tailer.Close()
	hub := live.NewHub()
	var bg sync.WaitGroup
	bg.Go(func() { kafka.Tail(ctx, tailer, log, hub.Apply) })
	defer bg.Wait() // before the client closes
	defer stop()

	// Derived, so that the signing key itself has only one use.
	viewerKey := sha256.Sum256([]byte("viewer-hash:" + secret))

	a := &api.API{
		Auth: authSvc, Clips: clipv1.NewClipServiceClient(clipConn), Uploads: uploadv1.NewUploadServiceClient(uploadConn),
		// Not a database check: the feed can do without the gateway's Postgres. If
		// an outage there made every replica unready, the feed would go down too.
		Ready: func(context.Context) error { return ctx.Err() }, Log: log, SecureCookie: secureCookie, MediaBaseURL: strings.TrimSuffix(mediaURL, "/"),
		Feed: feedv1.NewFeedServiceClient(feedConn), Limiter: &ratelimit.Limiter{Redis: rdb},
		ViewerKey: viewerKey[:], ClientIPHeader: clientIPHeader,
		Live: hub, Closing: ctx.Done(),
	}
	srv := &http.Server{
		Addr: addr, Handler: a.Routes(),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, IdleTimeout: 2 * time.Minute,
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.ListenAndServe() }()
	log.Info("listening", "addr", addr)

	select {
	case err := <-serveErr:
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down")
	sctx, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("shutdown: %w", err)
	}
	return nil
}

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
	uploadv1 "github.com/harry2611/clipforge/gen/upload/v1"
	"github.com/harry2611/clipforge/pkg/config"
	"github.com/harry2611/clipforge/pkg/grpcx"
	"github.com/harry2611/clipforge/pkg/logging"
	"github.com/harry2611/clipforge/pkg/pg"
	"github.com/harry2611/clipforge/pkg/reqid"
	"github.com/harry2611/clipforge/services/api-gateway/internal/api"
	"github.com/harry2611/clipforge/services/api-gateway/internal/auth"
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
	dbURL := cfg.Required("DATABASE_URL")
	secret := cfg.Required("JWT_SECRET")
	addr := cfg.String("HTTP_ADDR", ":8080")
	clipAddr := cfg.String("CLIP_SERVICE_ADDR", "localhost:9090")
	uploadAddr := cfg.String("UPLOAD_SERVICE_ADDR", "localhost:9091")
	mediaURL := cfg.Required("MEDIA_BASE_URL")
	accessTTL := cfg.Duration("ACCESS_TOKEN_TTL", 15*time.Minute)
	refreshTTL := cfg.Duration("REFRESH_TOKEN_TTL", 30*24*time.Hour)
	rpcTimeout := cfg.Duration("RPC_TIMEOUT", 2*time.Second)
	secureCookie := cfg.Bool("SECURE_COOKIE", true)
	grace := cfg.Duration("SHUTDOWN_TIMEOUT", 15*time.Second)
	if err := cfg.Err(); err != nil {
		return err
	}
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

	// Plaintext gRPC is acceptable only on the private service network.
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(reqid.UnaryClient, grpcx.UnaryTimeout(rpcTimeout, map[string]time.Duration{
			// Storage may take seconds to join the parts of a large file.
			uploadv1.UploadService_CompleteUpload_FullMethodName: completeTimeout,
		})),
	}
	clipConn, err := grpc.NewClient(clipAddr, opts...)
	if err != nil {
		return fmt.Errorf("clip-service client: %w", err)
	}
	defer clipConn.Close() //nolint:errcheck // process is exiting
	uploadConn, err := grpc.NewClient(uploadAddr, opts...)
	if err != nil {
		return fmt.Errorf("upload-service client: %w", err)
	}
	defer uploadConn.Close() //nolint:errcheck // process is exiting

	a := &api.API{
		Auth: authSvc, Clips: clipv1.NewClipServiceClient(clipConn), Uploads: uploadv1.NewUploadServiceClient(uploadConn),
		Ready: pool.Ping, Log: log, SecureCookie: secureCookie, MediaBaseURL: strings.TrimSuffix(mediaURL, "/"),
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

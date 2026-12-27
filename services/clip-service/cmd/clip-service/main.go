package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
	"github.com/harry2611/clipforge/pkg/config"
	"github.com/harry2611/clipforge/pkg/logging"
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

	srv := grpc.NewServer(grpc.ChainUnaryInterceptor(reqid.UnaryServer, logging.UnaryServer(log)))
	clipv1.RegisterClipServiceServer(srv, clip.NewServer(pool, log))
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

// Command rewind-server runs the Rewind engine: a gRPC API for clients and
// workers, plus a small HTTP endpoint for health checks.
//
// Configuration (environment):
//
//	DATABASE_URL  Postgres connection string (required)
//	GRPC_ADDR     default ":7233"
//	HTTP_ADDR     default ":7280" (health check, JSON API for the UI, the UI itself)
//	UI_DIR        directory with the built debugger UI (optional)
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"

	pb "rewind/gen/rewindv1"
	"rewind/internal/db"
	"rewind/internal/engine"
	"rewind/internal/server"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(log); err != nil {
		log.Error("server exiting", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return errors.New("DATABASE_URL is required")
	}
	// Postgres may still be starting (docker compose, chaos restarts): retry.
	var pool interface{ Close() }
	var eng *engine.Engine
	for attempt := 1; ; attempt++ {
		p, err := db.Connect(ctx, url)
		if err == nil {
			if err = db.Migrate(ctx, p); err == nil {
				pool, eng = p, engine.New(p)
				break
			}
			p.Close()
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		log.Warn("database not ready; retrying", "attempt", attempt, "err", err)
		time.Sleep(time.Second)
	}
	defer pool.Close()

	notifier := server.NewNotifier(url, log)
	go notifier.Run(ctx)

	gs := grpc.NewServer()
	pb.RegisterRewindServer(gs, server.New(eng, notifier, log))
	lis, err := net.Listen("tcp", env("GRPC_ADDR", ":7233"))
	if err != nil {
		return err
	}

	mux := http.NewServeMux()
	mux.Handle("/", server.HTTPAPI(eng, os.Getenv("UI_DIR"), log))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := eng.Store().Pool().Ping(r.Context()); err != nil {
			http.Error(w, "database unavailable: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	hs := &http.Server{Addr: env("HTTP_ADDR", ":7280"), Handler: mux, ReadHeaderTimeout: 10 * time.Second}

	errc := make(chan error, 2)
	go func() { errc <- gs.Serve(lis) }()
	go func() { errc <- hs.ListenAndServe() }()
	log.Info("rewind server listening", "grpc", lis.Addr().String(), "http", hs.Addr)

	select {
	case <-ctx.Done():
	case err := <-errc:
		return err
	}
	log.Info("shutting down")
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = hs.Shutdown(shutCtx)
	done := make(chan struct{})
	go func() { gs.GracefulStop(); close(done) }()
	select {
	case <-done:
	case <-shutCtx.Done():
		gs.Stop() // long polls would otherwise hold shutdown for up to their wait time
	}
	return nil
}

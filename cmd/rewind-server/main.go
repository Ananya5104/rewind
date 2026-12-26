// Command rewind-server runs the Rewind engine: a gRPC API for clients and
// workers, plus a small HTTP endpoint for health checks.
//
// Configuration (environment):
//
//	DATABASE_URL  Postgres connection string (required)
//	GRPC_ADDR     default ":7233"
//	HTTP_ADDR     default ":7280" (health check, JSON API for the UI, the UI itself)
//	UI_DIR        directory with the built debugger UI (optional)
//	REWIND_MAX_BACKLOG            reject starts on a queue with this many runnable
//	                              tasks waiting (default 1000; 0 = no limit)
//	REWIND_MAX_CONCURRENT_STARTS  concurrent start transactions (default 8; 0 = no limit)
//	REWIND_ARCHIVE_AFTER          archive finished runs older than this duration,
//	                              checked every minute (e.g. "168h"; unset = never)
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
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

// archiveLoop moves old finished runs to the archive tables every minute.
func archiveLoop(ctx context.Context, eng *engine.Engine, after time.Duration, log *slog.Logger) {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		total := 0
		for ctx.Err() == nil {
			n, err := eng.Store().ArchiveRuns(ctx, after, 1000)
			if err != nil {
				log.Warn("archiving failed; will retry", "err", err)
				break
			}
			total += n
			if n == 0 {
				break
			}
		}
		if total > 0 {
			log.Info("archived finished runs", "count", total, "older_than", after)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func envInt(k string, def int) int {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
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
	srv := server.New(eng, notifier, log)
	srv.Admission = server.NewAdmission(eng.Store().Pool(), log,
		envInt("REWIND_MAX_BACKLOG", 1000), envInt("REWIND_MAX_CONCURRENT_STARTS", 8))
	go srv.Admission.Run(ctx)
	if v := os.Getenv("REWIND_ARCHIVE_AFTER"); v != "" {
		after, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("REWIND_ARCHIVE_AFTER: %w", err)
		}
		go archiveLoop(ctx, eng, after, log)
	}
	pb.RegisterRewindServer(gs, srv)
	lis, err := net.Listen("tcp", env("GRPC_ADDR", ":7233"))
	if err != nil {
		return err
	}

	pub := server.PublicConfigFromEnv()
	if pub.Enabled {
		log.Info("public demo mode", "workflows", pub.Workflows, "rate_per_min", pub.RatePerMinute)
	}
	mux := http.NewServeMux()
	mux.Handle("/", server.HTTPAPI(eng, srv, os.Getenv("UI_DIR"), log, pub))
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

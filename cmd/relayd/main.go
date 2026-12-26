// Command relayd runs the relayd control plane, the delivery worker, or both
// in one process. Horizontal scaling is done by running multiple instances
// that share only Postgres (see docs/adr/ once it lands).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dhjohan/relayd/internal/api"
	"github.com/dhjohan/relayd/internal/config"
	"github.com/dhjohan/relayd/internal/store"
)

// shutdownTimeout bounds how long in-flight work may finish after SIGINT or
// SIGTERM before the process exits regardless.
const shutdownTimeout = 15 * time.Second

func main() {
	if err := run(); err != nil {
		slog.Error("relayd exited with error", "err", err)
		os.Exit(1)
	}
}

func run() error {
	var modeFlag string
	flag.StringVar(&modeFlag, "mode", "", "runtime mode: api, worker, or all (overrides RELAYD_MODE)")
	flag.Parse()

	cfg, err := config.Load(modeFlag)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	slog.SetDefault(newLogger(cfg.LogLevel, os.Stdout))
	slog.Info("relayd starting",
		"mode", string(cfg.Mode),
		"http_addr", cfg.HTTPAddr,
	)

	// The envelope has no consumer until the control-plane API lands; until
	// then a missing key is a warning, not a startup failure. Once endpoints
	// can be stored it becomes required (fail-fast), so the log states plainly
	// which state the process is in.
	if cfg.MasterKey == "" {
		slog.Warn("no master key configured; webhook signing secrets cannot be stored",
			"hint", "set RELAYD_MASTER_KEY to 32 base64-encoded bytes (openssl rand -base64 32)")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Bring up the database (when configured): migrate, then open the pool.
	// Readiness reflects a real pool ping instead of AlwaysReady. The DSN is
	// never logged — it may embed a password.
	ready, closePool, err := setupDatabase(ctx, cfg)
	if err != nil {
		return err
	}
	defer closePool()

	// errCh receives the HTTP server's terminal error (nil on clean stop),
	// so a failed bind exits non-zero instead of idling forever.
	errCh := make(chan error, 1)

	var srv *http.Server
	if cfg.Mode == config.ModeAPI || cfg.Mode == config.ModeAll {
		srv = newServer(cfg, ready)
		go func() {
			err := srv.ListenAndServe()
			if errors.Is(err, http.ErrServerClosed) {
				err = nil
			}
			errCh <- err
		}()
	}

	if cfg.Mode == config.ModeWorker || cfg.Mode == config.ModeAll {
		// The worker pool lands in a later step; keep the process alive so
		// `--mode=worker` is a valid deployment target from day one.
		slog.Info("worker mode enabled", "note", "worker pool lands in a later step; running idle")
	}

	select {
	case <-ctx.Done():
		slog.Info("shutdown signal received", "timeout", shutdownTimeout.String())
	case err := <-errCh:
		if err != nil {
			return fmt.Errorf("http server: %w", err)
		}
		// Server stopped without a signal; nothing left to do.
		return nil
	}

	if srv != nil {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("graceful shutdown: %w", err)
		}
	}

	slog.Info("shutdown complete")
	return nil
}

// setupDatabase brings up the datastore when a DSN is configured: it applies
// pending migrations, opens the application pool, and returns a readiness
// probe backed by a real pool ping. When no DSN is set (a transitional state
// until the control-plane API makes the database required), it logs a warning
// and falls back to AlwaysReady so the process still serves its health
// endpoints. The returned closePool is always safe to call.
//
// The DSN is never logged: it may embed a password.
func setupDatabase(ctx context.Context, cfg config.Config) (api.Readiness, func(), error) {
	noop := func() {}

	if cfg.DatabaseURL == "" {
		slog.Warn("no database configured; readiness reports ready without a dependency check",
			"hint", "set RELAYD_DATABASE_URL to enable the datastore (see .env.example)")
		return api.AlwaysReady, noop, nil
	}

	if err := store.Migrate(ctx, cfg.DatabaseURL); err != nil {
		return nil, noop, fmt.Errorf("migrations: %w", err)
	}

	pool, err := store.Open(ctx, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		return nil, noop, fmt.Errorf("database: %w", err)
	}

	slog.Info("database ready", "max_conns", cfg.DBMaxConns)
	return store.Readiness(pool), pool.Close, nil
}

// newServer builds the HTTP server with explicit timeouts on every field.
// No timeout is left at Go's default of "none".
func newServer(cfg config.Config, ready api.Readiness) *http.Server {
	return &http.Server{
		Addr:    cfg.HTTPAddr,
		Handler: api.NewRouter(ready),
		// ReadHeaderTimeout guards against Slowloris-style header stalls.
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
}

// newLogger returns a JSON slog logger at the configured level, writing to
// w (os.Stdout in production; a buffer in tests). Structured logs are the
// operator's primary window into delivery behavior.
func newLogger(level config.LogLevel, w io.Writer) *slog.Logger {
	var lvl slog.Level
	switch level {
	case config.Debug:
		lvl = slog.LevelDebug
	case config.Warn:
		lvl = slog.LevelWarn
	case config.Error:
		lvl = slog.LevelError
	case config.Info:
		lvl = slog.LevelInfo
	default:
		// Unreachable: config validation rejects other values. Defensive
		// default keeps the logger usable if that invariant ever changes.
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: lvl}))
}

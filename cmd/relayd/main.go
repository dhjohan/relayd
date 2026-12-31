// Command relayd runs the relayd control plane, the delivery worker, both in
// one process, or administrative subcommands (relayd admin create-tenant).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dhjohan/relayd/internal/api"
	"github.com/dhjohan/relayd/internal/clock"
	"github.com/dhjohan/relayd/internal/config"
	"github.com/dhjohan/relayd/internal/crypto"
	"github.com/dhjohan/relayd/internal/sender"
	"github.com/dhjohan/relayd/internal/store"
	"github.com/dhjohan/relayd/internal/worker"
)

func main() {
	if err := dispatch(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		slog.Error("relayd exited with error", "err", err)
		os.Exit(1)
	}
}

func dispatch(args []string, stdout, stderr io.Writer) error {
	if len(args) > 0 && args[0] == "admin" {
		return runAdmin(args[1:], stdout, stderr)
	}
	return runServer(args, stdout)
}

func runAdmin(args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("admin subcommand required (supported: create-tenant)")
	}
	switch args[0] {
	case "create-tenant":
		return runCreateTenant(args[1:], stdout, stderr)
	default:
		return fmt.Errorf("unknown admin subcommand %q (supported: create-tenant)", args[0])
	}
}

func runCreateTenant(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("create-tenant", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var name string
	fs.StringVar(&name, "name", "", "tenant name (required)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	name = strings.TrimSpace(name)
	if name == "" {
		return fmt.Errorf("--name is required")
	}

	cfg, err := config.LoadAdmin()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	// Keep stdout clean for the one-time JSON credential output.
	slog.SetDefault(newLogger(cfg.LogLevel, stderr))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := setupDatabase(ctx, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		return err
	}
	defer pool.Close()

	tenant, credential, err := store.NewTenantStore(pool).Create(ctx, name)
	if err != nil {
		return fmt.Errorf("create tenant: %w", err)
	}

	out := map[string]any{
		"id":         tenant.ID,
		"name":       tenant.Name,
		"api_key":    credential,
		"created_at": tenant.CreatedAt.UTC().Format(time.RFC3339),
	}
	if err := json.NewEncoder(stdout).Encode(out); err != nil {
		return fmt.Errorf("write tenant output: %w", err)
	}
	return nil
}

func runServer(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("relayd", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var modeFlag string
	fs.StringVar(&modeFlag, "mode", "", "runtime mode: api, worker, or all (overrides RELAYD_MODE)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(modeFlag)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	slog.SetDefault(newLogger(cfg.LogLevel, stdout))
	slog.Info("relayd starting",
		"mode", string(cfg.Mode),
		"http_addr", cfg.HTTPAddr,
	)

	masterKeyBytes, err := crypto.ParseMasterKey(cfg.MasterKey)
	if err != nil {
		return fmt.Errorf("parse master key: %w", err)
	}
	env, err := crypto.NewEnvelope(masterKeyBytes)
	if err != nil {
		return fmt.Errorf("init envelope: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := setupDatabase(ctx, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		return err
	}
	defer pool.Close()

	endpointStore, err := store.NewEndpointStore(pool, env, clock.RealClock{})
	if err != nil {
		return fmt.Errorf("init endpoint store: %w", err)
	}
	adapter := &apiAdapter{
		tenants:    store.NewTenantStore(pool),
		endpoints:  endpointStore,
		events:     store.NewEventStore(pool),
		deliveries: store.NewDeliveryStore(pool),
	}

	errCh := make(chan error, 2)

	// Build the worker pool FIRST (ModeAll): a NewPool failure must not leave the
	// HTTP server already listening.
	var workerDone chan struct{}
	if cfg.Mode == config.ModeWorker || cfg.Mode == config.ModeAll {
		workerID, err := worker.DefaultWorkerID()
		if err != nil {
			return fmt.Errorf("derive worker id: %w", err)
		}
		wp, err := worker.NewPool(worker.Config{
			WorkerID:        workerID,
			Concurrency:     cfg.WorkerConcurrency,
			PollInterval:    cfg.WorkerPollInterval,
			ShutdownTimeout: cfg.ShutdownTimeout,
		}, worker.Deps{
			Claims:    store.NewClaimStore(pool),
			Outcomes:  store.NewOutcomeStore(pool),
			Events:    store.NewEventStore(pool),
			Endpoints: endpointStore,
			Sender: sender.NewClient(sender.Config{
				AllowPrivateIPs: cfg.AllowPrivateIPs,
			}),
			Logger: slog.Default(),
		})
		if err != nil {
			return fmt.Errorf("init worker pool: %w", err)
		}
		workerDone = make(chan struct{})
		go func() {
			defer close(workerDone)
			if err := wp.Run(ctx); err != nil {
				errCh <- fmt.Errorf("worker pool: %w", err)
			}
		}()
		slog.Info("worker pool started",
			"worker_id", workerID,
			"concurrency", cfg.WorkerConcurrency,
			"allow_private_ips", cfg.AllowPrivateIPs,
		)
	}

	var srv *http.Server
	if cfg.Mode == config.ModeAPI || cfg.Mode == config.ModeAll {
		srv = newServer(cfg, api.NewControlPlaneRouter(store.Readiness(pool), adapter.deps()))
		go func() {
			err := srv.ListenAndServe()
			if errors.Is(err, http.ErrServerClosed) {
				err = nil
			}
			if err != nil {
				errCh <- fmt.Errorf("http server: %w", err)
				return
			}
			errCh <- nil
		}()
	}

	var runErr error
	select {
	case <-ctx.Done():
		slog.Info("shutdown signal received", "timeout", cfg.ShutdownTimeout.String())
	case err := <-errCh:
		runErr = err
		// Cancel ctx so a running worker stops claiming and drains before
		// defer pool.Close() fires (e.g. HTTP server failed to bind).
		stop()
	}

	if srv != nil {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil && runErr == nil {
			runErr = fmt.Errorf("graceful shutdown: %w", err)
		}
	}

	if workerDone != nil {
		<-workerDone
	}

	if runErr != nil {
		return runErr
	}
	slog.Info("shutdown complete")
	return nil
}

// setupDatabase applies pending migrations and opens the application pool.
// The DSN is never logged because it may embed a password.
func setupDatabase(ctx context.Context, databaseURL string, maxConns int32) (*pgxpool.Pool, error) {
	if err := store.Migrate(ctx, databaseURL); err != nil {
		return nil, fmt.Errorf("migrations: %w", err)
	}
	pool, err := store.Open(ctx, databaseURL, maxConns)
	if err != nil {
		return nil, fmt.Errorf("database: %w", err)
	}
	slog.Info("database ready", "max_conns", maxConns)
	return pool, nil
}

// newServer builds the HTTP server with explicit timeouts on every field.
func newServer(cfg config.Config, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
}

// newLogger returns a JSON slog logger at the configured level, writing to w.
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
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: lvl}))
}

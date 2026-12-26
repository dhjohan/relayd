// Package store owns relayd's Postgres access: the application connection
// pool, the goose migration runner, and the readiness probe.
//
// Per AGENTS.md, queue state transitions (pending/processing/delivered/
// dead_letter, circuit states) happen only via SQL defined here; no
// ad-hoc UPDATEs elsewhere.
package store

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"os"

	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the "pgx" database/sql driver
	"github.com/pressly/goose/v3"
	gooseLock "github.com/pressly/goose/v3/lock"

	"github.com/dhjohan/relayd/internal/api"
	"github.com/dhjohan/relayd/migrations"
)

// Open builds the application pool for databaseURL and verifies it with a
// ping, so an unreachable database fails startup instead of the first query.
// maxConns overrides the DSN's pool_max_conns when positive.
func Open(ctx context.Context, databaseURL string, maxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping database: %w", err)
	}
	return pool, nil
}

// Migrate applies all pending migrations to the database identified by
// databaseURL, serialised across replicas with a Postgres session-level
// advisory lock (goose's lock package) so concurrent startups cannot race
// the same migration. The advisory lock is released automatically if the
// holder crashes (its session ends), so a dead replica cannot block
// migrations forever; acquisition retries for up to five minutes before
// failing.
//
// It opens its own short-lived database/sql connection; the application
// pool is created separately (Open) after migrations succeed.
func Migrate(ctx context.Context, databaseURL string) error {
	sqlDB, err := sql.Open("pgx", databaseURL)
	if err != nil {
		return fmt.Errorf("open migration connection: %w", err)
	}
	defer func() { _ = sqlDB.Close() }()

	if err := sqlDB.PingContext(ctx); err != nil {
		return fmt.Errorf("connect for migrations: %w", err)
	}

	locker, err := gooseLock.NewPostgresSessionLocker()
	if err != nil {
		return fmt.Errorf("create migration locker: %w", err)
	}

	// The advisory lock is session-scoped: hold it on one dedicated
	// connection for the whole run.
	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		return fmt.Errorf("reserve lock connection: %w", err)
	}
	defer func() { _ = conn.Close() }()

	if err := locker.SessionLock(ctx, conn); err != nil {
		return fmt.Errorf("acquire migration lock: %w", err)
	}
	defer func() {
		// Best effort: if this fails (e.g. the context is already done),
		// closing conn ends the session, which releases the lock anyway.
		if err := locker.SessionUnlock(ctx, conn); err != nil {
			slog.Error("release migration lock", "err", err)
		}
	}()

	goose.SetLogger(gooseSlog{})
	goose.SetBaseFS(migrations.FS)
	if err := goose.SetDialect("postgres"); err != nil {
		return fmt.Errorf("set goose dialect: %w", err)
	}
	if err := goose.Up(sqlDB, "."); err != nil {
		return fmt.Errorf("apply migrations: %w", err)
	}
	return nil
}

// Readiness returns an api.Readiness that pings the pool: ready exactly
// while a fresh connection round-trip succeeds.
func Readiness(pool *pgxpool.Pool) api.Readiness {
	return func(ctx context.Context) error {
		return pool.Ping(ctx)
	}
}

// gooseSlog adapts goose's Printf/Fatalf logger to relayd's structured
// logging, so migration output carries the same JSON shape as everything
// else. Fatalf matches the stdlib logger's semantics goose defaults to:
// log, then exit.
type gooseSlog struct{}

func (gooseSlog) Printf(format string, v ...any) {
	slog.Info(fmt.Sprintf(format, v...))
}

func (gooseSlog) Fatalf(format string, v ...any) {
	slog.Error(fmt.Sprintf(format, v...))
	os.Exit(1)
}

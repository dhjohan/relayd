//go:build integration

// Integration tests for the store layer against a real Postgres.
//
// They run only with `-tags=integration` (see Makefile test-integration and
// the CI integration job) and require RELAYD_DATABASE_URL to point at a
// throwaway database. Locally: `docker compose up -d` then export the DSN
// from .env. CI supplies it via `services: postgres`.
//
// The suite fails loudly when the DSN is missing — a silently skipped suite
// is how schema regressions ship.
package store_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dhjohan/relayd/internal/api"
	"github.com/dhjohan/relayd/internal/store"
)

const dsnEnv = "RELAYD_DATABASE_URL"

func TestMain(m *testing.M) {
	if os.Getenv(dsnEnv) == "" {
		fmt.Fprintln(os.Stderr, "integration tests require RELAYD_DATABASE_URL (start Postgres with: docker compose up -d)")
		os.Exit(2)
	}
	os.Exit(m.Run())
}

func dsn() string { return os.Getenv(dsnEnv) }

// dropSchema removes every table, including the goose version table, so a
// test can exercise migration from a truly clean state.
func dropSchema(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	sqlDB, err := sql.Open("pgx", dsn())
	if err != nil {
		t.Fatalf("open sql: %v", err)
	}
	defer func() { _ = sqlDB.Close() }()

	if _, err := sqlDB.ExecContext(ctx,
		"DROP TABLE IF EXISTS delivery_attempts, deliveries, events, endpoints, tenants, goose_db_version CASCADE"); err != nil {
		t.Fatalf("drop schema: %v", err)
	}
}

// setupSchema resets the database to a fully migrated, data-free state.
// Every test starts here, so the suite is order-independent and safe under
// -shuffle: no test depends on another's leftovers.
func setupSchema(t *testing.T) {
	t.Helper()
	dropSchema(t)
	if err := store.Migrate(context.Background(), dsn()); err != nil {
		t.Fatalf("Migrate(): %v", err)
	}
}

func TestMigrateAppliesAndIsIdempotent(t *testing.T) {
	dropSchema(t)
	ctx := context.Background()

	// Applying twice must be a no-op the second time: this is what makes
	// "migrate on every startup" safe for multi-replica deploys.
	for i := range 2 {
		if err := store.Migrate(ctx, dsn()); err != nil {
			t.Fatalf("Migrate() run %d: %v", i+1, err)
		}
	}

	sqlDB, err := sql.Open("pgx", dsn())
	if err != nil {
		t.Fatalf("open sql: %v", err)
	}
	defer func() { _ = sqlDB.Close() }()

	var version int64
	err = sqlDB.QueryRowContext(ctx, "SELECT version_id FROM goose_db_version ORDER BY version_id DESC LIMIT 1").Scan(&version)
	if err != nil {
		t.Fatalf("reading goose version: %v", err)
	}
	if version != 1 {
		t.Errorf("goose version = %d, want 1 (latest migration)", version)
	}

	// Every domain table must exist after migrating.
	rows, err := sqlDB.QueryContext(ctx,
		"SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename")
	if err != nil {
		t.Fatalf("listing tables: %v", err)
	}
	defer func() { _ = rows.Close() }()
	tables := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scanning table: %v", err)
		}
		tables[name] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating tables: %v", err)
	}
	for _, want := range []string{"tenants", "endpoints", "events", "deliveries", "delivery_attempts"} {
		if !tables[want] {
			t.Errorf("table %q missing after migrate (have: %v)", want, tables)
		}
	}
}

func TestMigrateSerializesConcurrentReplicas(t *testing.T) {
	// Two goroutines stand in for two replicas starting at once, racing to
	// apply from a clean schema. The session-level advisory lock must
	// serialize them: both succeed, and the migration is applied exactly
	// once (the loser waits, then finds it already applied).
	dropSchema(t)
	ctx := context.Background()

	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = store.Migrate(ctx, dsn())
		}()
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("concurrent Migrate() %d: %v", i+1, err)
		}
	}

	sqlDB, err := sql.Open("pgx", dsn())
	if err != nil {
		t.Fatalf("open sql: %v", err)
	}
	defer func() { _ = sqlDB.Close() }()

	// goose records a baseline version_id=0 row, so counting is_applied
	// rows is not the right signal. Assert instead that migration 1 was
	// applied exactly once: two replicas racing must not double-apply.
	var applied int
	err = sqlDB.QueryRowContext(ctx,
		"SELECT count(*) FROM goose_db_version WHERE version_id = 1 AND is_applied").Scan(&applied)
	if err != nil {
		t.Fatalf("counting applied versions: %v", err)
	}
	if applied != 1 {
		t.Errorf("version 1 applied count = %d, want exactly 1 (no double-apply)", applied)
	}
}

func TestOpenPoolAndReadiness(t *testing.T) {
	setupSchema(t)
	ctx := context.Background()

	pool, err := store.Open(ctx, dsn(), 4)
	if err != nil {
		t.Fatalf("Open(): %v", err)
	}

	// Readiness must reflect the real pool: ready while it pings.
	srv := httptest.NewServer(api.NewRouter(store.Readiness(pool)))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	func() {
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("ready with live pool: status = %d, want %d", resp.StatusCode, http.StatusOK)
		}
	}()

	// After Close, the ping fails and readiness must report not-ready.
	pool.Close()
	resp2, err := http.Get(srv.URL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz after close: %v", err)
	}
	defer func() { _ = resp2.Body.Close() }()
	if resp2.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("ready after pool close: status = %d, want %d", resp2.StatusCode, http.StatusServiceUnavailable)
	}
}

// fixtureAPIKeyHash is a SHA-256-hex-shaped value the fixture tenant is
// inserted with; the uniqueness case reuses it to prove the UNIQUE
// constraint fires on a second tenant with the same hash.
var fixtureAPIKeyHash = strings.Repeat("d", 64)

// fixture is a fully-linked row set: tenant → endpoint + event → delivery.
type fixture struct {
	tenantID   string
	endpointID string
	eventID    string
	deliveryID string
	webhookID  string
}

func insertFixture(t *testing.T) fixture {
	t.Helper()
	ctx := context.Background()

	sqlDB, err := sql.Open("pgx", dsn())
	if err != nil {
		t.Fatalf("open sql: %v", err)
	}
	defer func() { _ = sqlDB.Close() }()

	f := fixture{webhookID: "msg_fixture_" + t.Name()}

	err = sqlDB.QueryRowContext(ctx,
		"INSERT INTO tenants (name, api_key_hash) VALUES ($1, $2) RETURNING id",
		"acme", fixtureAPIKeyHash).Scan(&f.tenantID)
	if err != nil {
		t.Fatalf("insert tenant: %v", err)
	}

	err = sqlDB.QueryRowContext(ctx, `
		INSERT INTO endpoints (tenant_id, url, secret_enc)
		VALUES ($1, 'https://example.com/hook', '\x00010203')
		RETURNING id`, f.tenantID).Scan(&f.endpointID)
	if err != nil {
		t.Fatalf("insert endpoint: %v", err)
	}

	err = sqlDB.QueryRowContext(ctx, `
		INSERT INTO events (tenant_id, event_type, payload, payload_hash, idempotency_key)
		VALUES ($1, 'order.created', '{"order_id": "ord_1", "amount": 4200}', repeat('a', 64), 'key-1')
		RETURNING id`, f.tenantID).Scan(&f.eventID)
	if err != nil {
		t.Fatalf("insert event: %v", err)
	}

	err = sqlDB.QueryRowContext(ctx, `
		INSERT INTO deliveries (tenant_id, event_id, endpoint_id, webhook_id)
		VALUES ($1, $2, $3, $4)
		RETURNING id`, f.tenantID, f.eventID, f.endpointID, f.webhookID).Scan(&f.deliveryID)
	if err != nil {
		t.Fatalf("insert delivery: %v", err)
	}
	return f
}

// pgErrorCode extracts the SQLSTATE of a pgx error, or "" when err is not a
// database error.
func pgErrorCode(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

func TestSchemaEnforcesInvariants(t *testing.T) {
	setupSchema(t)
	ctx := context.Background()
	f := insertFixture(t)

	sqlDB, err := sql.Open("pgx", dsn())
	if err != nil {
		t.Fatalf("open sql: %v", err)
	}
	defer func() { _ = sqlDB.Close() }()

	tests := []struct {
		name     string
		query    string
		args     []any
		wantCode string // SQLSTATE: 23505 unique_violation, 23514 check_violation, 23503 fk
	}{
		{
			name: "one delivery per event+endpoint",
			query: `INSERT INTO deliveries (tenant_id, event_id, endpoint_id, webhook_id)
			          VALUES ($1, $2, $3, $4)`,
			args:     []any{f.tenantID, f.eventID, f.endpointID, "msg_dup"},
			wantCode: "23505",
		},
		{
			name: "webhook_id is globally unique",
			query: `INSERT INTO deliveries (tenant_id, event_id, endpoint_id, webhook_id)
			          VALUES ($1, $2, $3, $4)`,
			// Same webhook_id as the fixture, but a fresh event/endpoint pair
			// so the (event_id, endpoint_id) unique index is not what fires.
			args:     []any{f.tenantID, newAuxEvent(t, sqlDB, ctx), newEndpoint(t, sqlDB, ctx, f.tenantID), f.webhookID},
			wantCode: "23505",
		},
		{
			name: "delivery status is constrained",
			query: `INSERT INTO deliveries (tenant_id, event_id, endpoint_id, webhook_id, status)
			          VALUES ($1, $2, $3, $4, 'shipped')`,
			args:     []any{f.tenantID, newAuxEvent(t, sqlDB, ctx), newEndpoint(t, sqlDB, ctx, f.tenantID), "msg_bad_status"},
			wantCode: "23514",
		},
		{
			name:     "api key hash is globally unique",
			query:    `INSERT INTO tenants (name, api_key_hash) VALUES ($1, $2)`,
			args:     []any{"other", fixtureAPIKeyHash},
			wantCode: "23505",
		},
		{
			name: "event idempotency key is unique per tenant",
			query: `INSERT INTO events (tenant_id, event_type, payload, payload_hash, idempotency_key)
			          VALUES ($1, 'order.created', '{"order_id": "ord_1", "amount": 4300}', repeat('a', 64), 'key-1')`,
			args:     []any{f.tenantID},
			wantCode: "23505",
		},
		{
			name:     "attempt number is unique per delivery",
			query:    `INSERT INTO delivery_attempts (delivery_id, attempt_num) VALUES ($1, 1)`,
			args:     []any{f.deliveryID},
			wantCode: "23505", // second attempt 1; the first is inserted below
		},
		{
			name: "endpoint URL must be http(s)",
			query: `INSERT INTO endpoints (tenant_id, url, secret_enc)
			          VALUES ($1, 'ftp://example.com', '\x00')`,
			args:     []any{f.tenantID},
			wantCode: "23514",
		},
	}

	// Insert one real attempt so the unique-per-delivery check has a baseline.
	if _, err := sqlDB.ExecContext(ctx,
		"INSERT INTO delivery_attempts (delivery_id, attempt_num) VALUES ($1, 1)", f.deliveryID); err != nil {
		t.Fatalf("baseline attempt insert: %v", err)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := sqlDB.ExecContext(ctx, tt.query, tt.args...)
			if err == nil {
				t.Fatalf("query succeeded, want SQLSTATE %s", tt.wantCode)
			}
			if got := pgErrorCode(err); got != tt.wantCode {
				t.Errorf("SQLSTATE = %q, want %q (err: %v)", got, tt.wantCode, err)
			}
		})
	}
}

func TestQueueIndexesExist(t *testing.T) {
	// The claim/reaper/DLQ queries depend on the four partial indexes and
	// the joins on the FK indexes; assert they ship with the schema so a
	// future migration cannot drop them silently.
	setupSchema(t)
	ctx := context.Background()

	sqlDB, err := sql.Open("pgx", dsn())
	if err != nil {
		t.Fatalf("open sql: %v", err)
	}
	defer func() { _ = sqlDB.Close() }()

	rows, err := sqlDB.QueryContext(ctx,
		"SELECT indexname FROM pg_indexes WHERE schemaname = 'public'")
	if err != nil {
		t.Fatalf("listing indexes: %v", err)
	}
	defer func() { _ = rows.Close() }()
	indexes := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scanning index: %v", err)
		}
		indexes[name] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating indexes: %v", err)
	}

	for _, want := range []string{
		"idx_deliveries_pending",
		"idx_deliveries_processing_lease",
		"idx_deliveries_endpoint_inflight",
		"idx_deliveries_dlq",
		"deliveries_tenant_idx",
		"deliveries_endpoint_idx",
		"endpoints_tenant_idx",
	} {
		if !indexes[want] {
			t.Errorf("index %q missing (have: %v)", want, indexes)
		}
	}
}

// newAuxEvent inserts a minimal event and returns its id (used when a test
// needs a fresh FK target without disturbing the fixture).
func newAuxEvent(t *testing.T, sqlDB *sql.DB, ctx context.Context) string {
	t.Helper()
	var id string
	err := sqlDB.QueryRowContext(ctx, `
		INSERT INTO events (tenant_id, event_type, payload, payload_hash, idempotency_key)
		VALUES (
			(SELECT id FROM tenants LIMIT 1),
			'aux.event', '{}', repeat('b', 64), 'aux-' || gen_random_uuid()::text
		) RETURNING id`).Scan(&id)
	if err != nil {
		t.Fatalf("aux event insert: %v", err)
	}
	return id
}

// newEndpoint inserts an auxiliary endpoint for a tenant and returns its id.
func newEndpoint(t *testing.T, sqlDB *sql.DB, ctx context.Context, tenantID string) string {
	t.Helper()
	var id string
	err := sqlDB.QueryRowContext(ctx, `
		INSERT INTO endpoints (tenant_id, url, secret_enc)
		VALUES ($1, 'https://aux.example.com/hook', '\x00')
		RETURNING id`, tenantID).Scan(&id)
	if err != nil {
		t.Fatalf("aux endpoint insert: %v", err)
	}
	return id
}

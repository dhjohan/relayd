//go:build integration

// Integration tests for the delivery worker pool and the lease reaper
// against a real Postgres and a live mock receiver. They run only with
// `-tags=integration` and RELAYD_DATABASE_URL exported.
package worker

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/dhjohan/relayd/internal/clock"
	"github.com/dhjohan/relayd/internal/crypto"
	"github.com/dhjohan/relayd/internal/sender"
	"github.com/dhjohan/relayd/internal/store"
	"github.com/dhjohan/relayd/pkg/webhookverify"
)

const workerDSNEnv = "RELAYD_DATABASE_URL"

func TestMain(m *testing.M) {
	if os.Getenv(workerDSNEnv) == "" {
		fmt.Fprintln(os.Stderr, "worker integration tests require RELAYD_DATABASE_URL")
		os.Exit(2)
	}
	os.Exit(m.Run())
}

func workerDSN() string { return os.Getenv(workerDSNEnv) }

// dropAllTables resets the database so every test starts from a migrated,
// data-free state.
func dropAllTables(t *testing.T) {
	t.Helper()
	sqlDB, err := sql.Open("pgx", workerDSN())
	if err != nil {
		t.Fatalf("open sql: %v", err)
	}
	defer func() { _ = sqlDB.Close() }()
	if _, err := sqlDB.ExecContext(context.Background(),
		"DROP TABLE IF EXISTS delivery_attempts, deliveries, events, endpoints, tenants, goose_db_version CASCADE"); err != nil {
		t.Fatalf("drop schema: %v", err)
	}
}

// workerEnv bundles the real stores and a tenant for pool scenarios.
type workerEnv struct {
	pool      *pgxpool.Pool
	tenantID  string
	endpoints *store.EndpointStore
	events    *store.EventStore
	claims    *store.ClaimStore
	outcomes  *store.OutcomeStore
}

func setupWorkerEnv(t *testing.T) *workerEnv {
	t.Helper()
	dropAllTables(t)
	if err := store.Migrate(context.Background(), workerDSN()); err != nil {
		t.Fatalf("Migrate(): %v", err)
	}
	pool, err := store.Open(context.Background(), workerDSN(), 8)
	if err != nil {
		t.Fatalf("Open(): %v", err)
	}
	t.Cleanup(pool.Close)

	key := make([]byte, crypto.KeySize)
	for i := range key {
		key[i] = byte(i + 1)
	}
	env, err := crypto.NewEnvelope(key)
	if err != nil {
		t.Fatalf("NewEnvelope(): %v", err)
	}
	endpoints, err := store.NewEndpointStore(pool, env, clock.RealClock{})
	if err != nil {
		t.Fatalf("NewEndpointStore(): %v", err)
	}
	tenant, _, err := store.NewTenantStore(pool).Create(context.Background(), "worker-it")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	return &workerEnv{
		pool:      pool,
		tenantID:  tenant.ID,
		endpoints: endpoints,
		events:    store.NewEventStore(pool),
		claims:    store.NewClaimStore(pool),
		outcomes:  store.NewOutcomeStore(pool),
	}
}

// newEndpoint creates an endpoint pointing at url and returns its id and
// plaintext secret.
func (e *workerEnv) newEndpoint(t *testing.T, url string, maxConcurrency *int) (string, string) {
	t.Helper()
	in := store.CreateEndpointInput{URL: url}
	if maxConcurrency != nil {
		in.MaxConcurrency = maxConcurrency
	}
	ep, secret, err := e.endpoints.Create(context.Background(), e.tenantID, in)
	if err != nil {
		t.Fatalf("create endpoint %s: %v", url, err)
	}
	return ep.ID, secret
}

// ingestedDelivery identifies one fan-out delivery.
type ingestedDelivery struct {
	id        string
	webhookID string
}

// ingest fans one event out and returns the created deliveries.
func (e *workerEnv) ingest(t *testing.T, idem string) []ingestedDelivery {
	t.Helper()
	body := fmt.Sprintf(`{"order_id":"ord_%s"}`, idem)
	ev, created, err := e.events.Ingest(context.Background(), e.tenantID, "order.created", idem, []byte(body), store.HashPayload([]byte(body)))
	if err != nil {
		t.Fatalf("ingest %s: %v", idem, err)
	}
	if !created {
		t.Fatalf("ingest %s: expected created=true", idem)
	}
	rows, err := e.pool.Query(context.Background(), `
		SELECT id::text, webhook_id FROM deliveries WHERE event_id = $1 ORDER BY id::text`, ev.ID)
	if err != nil {
		t.Fatalf("list deliveries: %v", err)
	}
	defer rows.Close()
	out := []ingestedDelivery{}
	for rows.Next() {
		var d ingestedDelivery
		if err := rows.Scan(&d.id, &d.webhookID); err != nil {
			t.Fatalf("scan delivery: %v", err)
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate deliveries: %v", err)
	}
	return out
}

// countDeliveries counts rows in one status.
func (e *workerEnv) countDeliveries(t *testing.T, status string) int {
	t.Helper()
	var n int
	if err := e.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM deliveries WHERE status = $1`, status).Scan(&n); err != nil {
		t.Fatalf("count %s deliveries: %v", status, err)
	}
	return n
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for %s", timeout, what)
}

// newTestSender builds a sender that may reach the loopback httptest server,
// with a per-request deadline (2s) well under the claim lease (30s) so queued
// work can never outlive its lease.
func newTestSender() *sender.Client {
	return sender.NewClient(sender.Config{AllowPrivateIPs: true, Timeout: 2 * time.Second})
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func ptrInt(v int) *int { return &v }

// hookServer is the mock receiver: it verifies Standard Webhooks signatures
// with the endpoint's real secret, counts hits per webhook-id, and can fail
// the first N attempts per id, deny permanently, or delay responses.
type hookServer struct {
	t       *testing.T
	mu      sync.Mutex
	counts  map[string]int
	fails   map[string]int
	deny    map[string]bool
	secrets map[string][]string // path -> secrets (current first)
	delay   time.Duration
	srv     *httptest.Server
}

func newHookServer(t *testing.T, delay time.Duration) *hookServer {
	t.Helper()
	h := &hookServer{
		t:       t,
		counts:  map[string]int{},
		fails:   map[string]int{},
		deny:    map[string]bool{},
		secrets: map[string][]string{},
		delay:   delay,
	}
	h.srv = httptest.NewServer(http.HandlerFunc(h.handle))
	t.Cleanup(h.srv.Close)
	return h
}

// addPath registers a receiver path and returns its full URL. The endpoint's
// secret is only known after creating the endpoint row, so secrets are set
// separately with setSecrets before any request can arrive.
func (h *hookServer) addPath(path string) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.secrets[path] = nil
	return h.srv.URL + path
}

func (h *hookServer) setSecrets(path string, secrets ...string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.secrets[path] = secrets
}

// failNext makes the next n attempts per webhook-id respond 500.
func (h *hookServer) failNext(webhookID string, n int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.fails[webhookID] = n
}

func (h *hookServer) hits(webhookID string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.counts[webhookID]
}

func (h *hookServer) handle(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		h.t.Errorf("receiver read body: %v", err)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	h.mu.Lock()
	secrets, ok := h.secrets[r.URL.Path]
	h.mu.Unlock()
	if !ok {
		h.t.Errorf("unexpected receiver path %q", r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
		return
	}

	// The wire contract: headers must verify against the endpoint's real
	// secret and the exact payload bytes.
	verifier, err := webhookverify.New(secrets...)
	if err != nil {
		h.t.Errorf("build verifier: %v", err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	if err := verifier.VerifyHTTP(r.Header, body); err != nil {
		h.t.Errorf("signature verification failed for %s: %v", r.Header.Get(webhookverify.HeaderID), err)
		w.WriteHeader(http.StatusUnauthorized)
		return
	}

	id := r.Header.Get(webhookverify.HeaderID)
	h.mu.Lock()
	h.counts[id]++
	remaining := h.fails[id]
	if remaining > 0 {
		h.fails[id] = remaining - 1
	}
	denied := h.deny[id]
	delay := h.delay
	h.mu.Unlock()

	if delay > 0 {
		time.Sleep(delay)
	}
	switch {
	case remaining > 0:
		w.WriteHeader(http.StatusInternalServerError)
	case denied:
		w.WriteHeader(http.StatusNotFound)
	default:
		w.WriteHeader(http.StatusOK)
	}
}

// runPool starts a pool and returns its cancel and Run's result channel.
func runPool(t *testing.T, p *Pool) (context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()
	return cancel, done
}

func stopPool(t *testing.T, cancel context.CancelFunc, done <-chan error) {
	t.Helper()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Pool.Run(): %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Pool.Run() did not return after cancel")
	}
}

// TestPoolDeliversAll is the Phase-4 done criterion at pool scale: concurrent
// senders claim many deliveries and every single one is attempted, delivered
// exactly once, signature-verified by the receiver, and audited.
func TestPoolDeliversAll(t *testing.T) {
	e := setupWorkerEnv(t)
	hook := newHookServer(t, 0)
	urlA := hook.addPath("/ep/a")
	urlB := hook.addPath("/ep/b")
	_, secretA := e.newEndpoint(t, urlA, ptrInt(100))
	_, secretB := e.newEndpoint(t, urlB, ptrInt(100))
	hook.setSecrets("/ep/a", secretA)
	hook.setSecrets("/ep/b", secretB)

	const events = 100
	for i := 0; i < events; i++ {
		e.ingest(t, fmt.Sprintf("idem-pool-%d", i))
	}
	// 100 events x 2 endpoints = 200 deliveries.
	if got := e.countDeliveries(t, "pending"); got != 2*events {
		t.Fatalf("pending deliveries = %d, want %d", got, 2*events)
	}

	p, err := NewPool(Config{
		WorkerID:     "pool-worker",
		Concurrency:  8,
		ClaimBatch:   25,
		PollInterval: 20 * time.Millisecond,
	}, Deps{
		Claims:    e.claims,
		Outcomes:  e.outcomes,
		Events:    e.events,
		Endpoints: e.endpoints,
		Sender:    newTestSender(),
		Logger:    discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewPool(): %v", err)
	}
	cancel, done := runPool(t, p)

	want := 2 * events
	waitFor(t, 30*time.Second, "all deliveries delivered", func() bool {
		return e.countDeliveries(t, "delivered") == want
	})
	stopPool(t, cancel, done)

	if got := e.countDeliveries(t, "pending"); got != 0 {
		t.Errorf("pending after run = %d, want 0", got)
	}
	if got := e.countDeliveries(t, "processing"); got != 0 {
		t.Errorf("processing after run = %d, want 0", got)
	}

	// Every delivery has exactly one clean, successful attempt row.
	var attempts, badAttempts int
	if err := e.pool.QueryRow(context.Background(), `
		SELECT count(*),
		       count(*) FILTER (WHERE attempt_num <> 1 OR http_status IS DISTINCT FROM 200)
		FROM delivery_attempts`).Scan(&attempts, &badAttempts); err != nil {
		t.Fatalf("count attempts: %v", err)
	}
	if attempts != want || badAttempts != 0 {
		t.Errorf("attempt rows = %d (bad %d), want %d clean", attempts, badAttempts, want)
	}
}

// TestPoolRetriesUntilDelivered proves the failure path: a flaky receiver is
// retried until success, with one audit row per attempt and the retry flag
// set for the fair claim.
func TestPoolRetriesUntilDelivered(t *testing.T) {
	e := setupWorkerEnv(t)
	hook := newHookServer(t, 0)
	url := hook.addPath("/flaky")
	_, secret := e.newEndpoint(t, url, nil)
	hook.setSecrets("/flaky", secret)

	dels := []ingestedDelivery{}
	for i := 0; i < 5; i++ {
		dels = append(dels, e.ingest(t, fmt.Sprintf("idem-retry-%d", i))...)
	}
	for _, d := range dels {
		hook.failNext(d.webhookID, 2) // two 500s, then success
	}

	p, err := NewPool(Config{
		WorkerID:     "retry-worker",
		Concurrency:  4,
		PollInterval: 20 * time.Millisecond,
		RetryDelay:   20 * time.Millisecond,
	}, Deps{
		Claims:    e.claims,
		Outcomes:  e.outcomes,
		Events:    e.events,
		Endpoints: e.endpoints,
		Sender:    newTestSender(),
		Logger:    discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewPool(): %v", err)
	}
	cancel, done := runPool(t, p)
	waitFor(t, 20*time.Second, "all retried deliveries delivered", func() bool {
		return e.countDeliveries(t, "delivered") == len(dels)
	})
	stopPool(t, cancel, done)

	for _, d := range dels {
		if got := hook.hits(d.webhookID); got != 3 {
			t.Errorf("webhook %s received %d times, want 3 (two failures, one success)", d.webhookID, got)
		}
		var rows int
		if err := e.pool.QueryRow(context.Background(), `
			SELECT count(*) FROM delivery_attempts WHERE delivery_id = $1`, d.id).Scan(&rows); err != nil {
			t.Fatalf("count attempts for %s: %v", d.id, err)
		}
		if rows != 3 {
			t.Errorf("delivery %s has %d attempt rows, want 3", d.id, rows)
		}
		raw := readWorkerDelivery(t, e, d.id)
		if !raw.isRetry {
			t.Errorf("delivery %s is_retry = false, want true after retries", d.id)
		}
		if raw.status != "delivered" || raw.httpStatus == nil || *raw.httpStatus != 200 {
			t.Errorf("delivery %s final state = %q/%v, want delivered/200", d.id, raw.status, raw.httpStatus)
		}
	}
	if got := e.countDeliveries(t, "dead_letter"); got != 0 {
		t.Errorf("dead_letter = %d, want 0 (max_attempts not reached)", got)
	}
}

type workerDeliveryRow struct {
	status     string
	lockedBy   *string
	attemptCnt int
	httpStatus *int
	isRetry    bool
}

func readWorkerDelivery(t *testing.T, e *workerEnv, id string) workerDeliveryRow {
	t.Helper()
	var r workerDeliveryRow
	err := e.pool.QueryRow(context.Background(), `
		SELECT status, locked_by, attempt_count, last_http_status, is_retry
		FROM deliveries WHERE id = $1`, id).Scan(
		&r.status, &r.lockedBy, &r.attemptCnt, &r.httpStatus, &r.isRetry)
	if err != nil {
		t.Fatalf("read delivery %s: %v", id, err)
	}
	return r
}

// TestPoolShutdownReleasesUnstarted proves the graceful-shutdown contract:
// the in-flight send finishes and commits, queued-but-unstarted claimed rows
// go back to pending immediately, and no row is left leased by this worker.
func TestPoolShutdownReleasesUnstarted(t *testing.T) {
	e := setupWorkerEnv(t)
	hook := newHookServer(t, 300*time.Millisecond) // slow receiver
	url := hook.addPath("/slow")
	_, secret := e.newEndpoint(t, url, ptrInt(100))
	hook.setSecrets("/slow", secret)

	const total = 20
	for i := 0; i < total; i++ {
		e.ingest(t, fmt.Sprintf("idem-shutdown-%d", i))
	}

	p, err := NewPool(Config{
		WorkerID:        "shutdown-worker",
		Concurrency:     1, // one send at a time: 1 in flight, the rest queued
		ClaimBatch:      50,
		PollInterval:    20 * time.Millisecond,
		ShutdownTimeout: 2 * time.Second,
	}, Deps{
		Claims:    e.claims,
		Outcomes:  e.outcomes,
		Events:    e.events,
		Endpoints: e.endpoints,
		Sender:    newTestSender(),
		Logger:    discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewPool(): %v", err)
	}
	cancel, done := runPool(t, p)
	time.Sleep(100 * time.Millisecond) // let the claim + first send start
	stopPool(t, cancel, done)

	if got := e.countDeliveries(t, "delivered"); got != 1 {
		t.Errorf("delivered = %d, want 1 (the in-flight send finished)", got)
	}
	if got := e.countDeliveries(t, "pending"); got != total-1 {
		t.Errorf("pending = %d, want %d (unstarted claimed rows released)", got, total-1)
	}
	if got := e.countDeliveries(t, "processing"); got != 0 {
		t.Errorf("processing = %d, want 0", got)
	}

	// Released rows are unowned, due now, and carry no reserved attempt.
	var leased int
	if err := e.pool.QueryRow(context.Background(), `
		SELECT count(*) FROM deliveries
		WHERE status = 'pending' AND (locked_by IS NOT NULL OR lease_until IS NOT NULL OR attempt_count <> 0)`).Scan(&leased); err != nil {
		t.Fatalf("check released rows: %v", err)
	}
	if leased != 0 {
		t.Errorf("%d released rows still carry lease state or a reserved attempt", leased)
	}
	// Exactly one attempt (the in-flight delivery) was audited.
	var attempts int
	if err := e.pool.QueryRow(context.Background(), `SELECT count(*) FROM delivery_attempts`).Scan(&attempts); err != nil {
		t.Fatalf("count attempts: %v", err)
	}
	if attempts != 1 {
		t.Errorf("attempt rows = %d, want 1", attempts)
	}
}

// TestReaperRecoversExpiredLease simulates a crashed worker: a claimed
// delivery with an expired lease is reclaimed by the reaper and immediately
// claimable by a healthy worker.
func TestReaperRecoversExpiredLease(t *testing.T) {
	e := setupWorkerEnv(t)
	// The endpoint only feeds the fan-out; nothing is delivered here.
	e.newEndpoint(t, "https://example.com/reaper", nil)
	dels := e.ingest(t, "idem-reaper-1")
	if len(dels) != 1 {
		t.Fatalf("deliveries = %d, want 1", len(dels))
	}
	d := dels[0]

	claimed, err := e.claims.Claim(context.Background(), "crashed-worker", 10)
	if err != nil {
		t.Fatalf("Claim(): %v", err)
	}
	if len(claimed) != 1 || claimed[0].ID != d.id {
		t.Fatalf("claim = %+v, want %s", claimed, d.id)
	}
	if _, err := e.pool.Exec(context.Background(),
		`UPDATE deliveries SET lease_until = now() - interval '1 second' WHERE id = $1`, d.id); err != nil {
		t.Fatalf("expire lease: %v", err)
	}

	reaper := NewReaper(e.outcomes, 20*time.Millisecond, discardLogger())
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	done := make(chan struct{})
	go func() { reaper.Run(ctx); close(done) }()
	<-done

	raw := readWorkerDelivery(t, e, d.id)
	if raw.status != "pending" {
		t.Fatalf("status after reap = %q, want pending", raw.status)
	}
	if raw.lockedBy != nil {
		t.Errorf("locked_by = %v, want nil after reap", *raw.lockedBy)
	}
	if raw.attemptCnt != 1 {
		t.Errorf("attempt_count = %d, want 1 (an attempt may have executed)", raw.attemptCnt)
	}

	// A healthy worker can claim the recovered delivery once its retry delay
	// (the reaper's fixed 5s) has elapsed.
	if _, err := e.pool.Exec(context.Background(),
		`UPDATE deliveries SET next_attempt_at = now() WHERE id = $1`, d.id); err != nil {
		t.Fatalf("elapse retry delay: %v", err)
	}
	again, err := e.claims.Claim(context.Background(), "worker-fresh", 10)
	if err != nil {
		t.Fatalf("re-Claim(): %v", err)
	}
	if len(again) != 1 || again[0].ID != d.id {
		t.Fatalf("re-claim = %+v, want %s", again, d.id)
	}
	if again[0].AttemptCount != 2 {
		t.Errorf("re-claim attempt_count = %d, want 2", again[0].AttemptCount)
	}
}

// TestReaperDeadLettersExhausted proves the reaper's terminal branch: a
// crashed worker whose delivery had already spent its last attempt gets it
// dead-lettered, not requeued.
func TestReaperDeadLettersExhausted(t *testing.T) {
	e := setupWorkerEnv(t)
	e.newEndpoint(t, "https://example.com/reaper-dead", nil)
	dels := e.ingest(t, "idem-reaper-dead")
	d := dels[0]

	if _, err := e.claims.Claim(context.Background(), "crashed-worker", 10); err != nil {
		t.Fatalf("Claim(): %v", err)
	}
	if _, err := e.pool.Exec(context.Background(), `
		UPDATE deliveries SET attempt_count = max_attempts, lease_until = now() - interval '1 second'
		WHERE id = $1`, d.id); err != nil {
		t.Fatalf("exhaust and expire: %v", err)
	}

	reaper := NewReaper(e.outcomes, 20*time.Millisecond, discardLogger())
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	done := make(chan struct{})
	go func() { reaper.Run(ctx); close(done) }()
	<-done

	raw := readWorkerDelivery(t, e, d.id)
	if raw.status != "dead_letter" {
		t.Fatalf("status after reap = %q, want dead_letter", raw.status)
	}
}

// TestPoolDeadLettersExhaustedDelivery proves the pool-level end state for a
// permanently failing receiver: Phase-4 semantics retry with a fixed delay
// until max_attempts is reached, then the delivery dead-letters — nothing is
// retried forever.
func TestPoolDeadLettersExhaustedDelivery(t *testing.T) {
	e := setupWorkerEnv(t)
	hook := newHookServer(t, 0)
	url := hook.addPath("/gone")
	_, secret := e.newEndpoint(t, url, nil)
	hook.setSecrets("/gone", secret)

	dels := e.ingest(t, "idem-terminal-1")
	d := dels[0]
	hook.mu.Lock()
	hook.deny[d.webhookID] = true // always 404
	hook.mu.Unlock()

	p, err := NewPool(Config{
		WorkerID:     "terminal-worker",
		Concurrency:  2,
		PollInterval: 20 * time.Millisecond,
		RetryDelay:   20 * time.Millisecond,
	}, Deps{
		Claims:    e.claims,
		Outcomes:  e.outcomes,
		Events:    e.events,
		Endpoints: e.endpoints,
		Sender:    newTestSender(),
		Logger:    discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewPool(): %v", err)
	}
	cancel, done := runPool(t, p)
	waitFor(t, 20*time.Second, "exhausted delivery dead-lettered", func() bool {
		return e.countDeliveries(t, "dead_letter") == 1
	})
	stopPool(t, cancel, done)

	raw := readWorkerDelivery(t, e, d.id)
	if raw.status != "dead_letter" {
		t.Errorf("status = %q, want dead_letter", raw.status)
	}
	if raw.attemptCnt != 8 {
		t.Errorf("attempt_count = %d, want 8 (max_attempts)", raw.attemptCnt)
	}
	if got := hook.hits(d.webhookID); got != 8 {
		t.Errorf("receiver hits = %d, want 8 (one per attempt, none wasted)", got)
	}
}

//go:build integration

// Integration tests for the worker-side outcome transitions (complete,
// reschedule, release) and the lease reaper, against a real Postgres.
package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dhjohan/relayd/internal/clock"
	"github.com/dhjohan/relayd/internal/store"
)

// outcomeFixture holds one tenant with one endpoint and a helper to fan out
// fresh deliveries.
type outcomeFixture struct {
	f         *claimFixture
	endpoint  string
	deliverID string
}

func setupOutcomeFixture(t *testing.T) *outcomeFixture {
	t.Helper()
	f := setupClaimWorkers(t)
	epID := f.newEndpoint(t, "outcome-hook", nil)
	refs := f.ingest(t, "idem-outcome")
	if len(refs) != 1 {
		t.Fatalf("deliveries = %d, want 1", len(refs))
	}
	return &outcomeFixture{f: f, endpoint: epID, deliverID: refs[0].id}
}

func TestOutcomeComplete(t *testing.T) {
	fx := setupOutcomeFixture(t)
	ctx := context.Background()

	outcomes := store.NewOutcomeStore(fx.f.pool)

	// Claim, then complete: the delivery is delivered, the lease is cleared,
	// and the attempt row records the response.
	claimed, err := fx.f.claim.Claim(ctx, "worker-a", 10)
	if err != nil {
		t.Fatalf("Claim(): %v", err)
	}
	if len(claimed) != 1 {
		t.Fatalf("claimed = %d, want 1", len(claimed))
	}
	d := claimed[0]

	if err := outcomes.Complete(ctx, store.AttemptResult{
		DeliveryID: d.ID,
		WorkerID:   "worker-a",
		AttemptNum: d.AttemptCount,
		HTTPStatus: ptr(200),
		Snippet:    "ok",
		LatencyMS:  42,
	}); err != nil {
		t.Fatalf("Complete(): %v", err)
	}

	raw := readDelivery(t, ctx, fx.f.pool, d.ID)
	if raw.Status != "delivered" {
		t.Errorf("status = %q, want delivered", raw.Status)
	}
	if raw.LockedBy != nil {
		t.Errorf("locked_by = %v, want nil after completion", *raw.LockedBy)
	}
	if raw.LeaseUntil != nil {
		t.Errorf("lease_until = %v, want nil after completion", *raw.LeaseUntil)
	}

	var attempt struct {
		num     int
		status  *int
		snippet string
		latency int
	}
	err = fx.f.pool.QueryRow(ctx, `
		SELECT attempt_num, http_status, response_snippet, latency_ms
		FROM delivery_attempts WHERE delivery_id = $1`, d.ID).Scan(
		&attempt.num, &attempt.status, &attempt.snippet, &attempt.latency)
	if err != nil {
		t.Fatalf("read attempt row: %v", err)
	}
	if attempt.num != 1 {
		t.Errorf("attempt_num = %d, want 1", attempt.num)
	}
	if attempt.status == nil || *attempt.status != 200 {
		t.Errorf("http_status = %v, want 200", attempt.status)
	}
	if attempt.snippet != "ok" || attempt.latency != 42 {
		t.Errorf("snippet/latency = %q/%d, want ok/42", attempt.snippet, attempt.latency)
	}

	// Re-completing the same attempt (a worker retrying the call after a
	// lost ack) must not violate the unique constraint: the upsert re-records
	// the same attempt row, and the lease guard cleanly refuses the status
	// change because the delivery is already delivered.
	if err := outcomes.Complete(ctx, store.AttemptResult{
		DeliveryID: d.ID,
		WorkerID:   "worker-a",
		AttemptNum: d.AttemptCount,
		HTTPStatus: ptr(200),
		Snippet:    "ok",
		LatencyMS:  43,
	}); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("re-Complete(): err = %v, want ErrLeaseLost", err)
	}
	var attemptRows int
	if err := fx.f.pool.QueryRow(ctx,
		`SELECT count(*) FROM delivery_attempts WHERE delivery_id = $1 AND attempt_num = $2`,
		d.ID, d.AttemptCount).Scan(&attemptRows); err != nil {
		t.Fatalf("count attempt rows: %v", err)
	}
	if attemptRows != 1 {
		t.Errorf("attempt rows after re-complete = %d, want 1 (no duplicate)", attemptRows)
	}

	// A second complete of the same attempt with a *different* worker is a
	// lost lease: the row is no longer processing under that worker.
	if err := outcomes.Complete(ctx, store.AttemptResult{
		DeliveryID: d.ID,
		WorkerID:   "worker-b",
		AttemptNum: d.AttemptCount,
		HTTPStatus: ptr(500),
	}); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("Complete() as a stale worker: err = %v, want ErrLeaseLost", err)
	}
}

func TestOutcomeRescheduleAndDeadLetter(t *testing.T) {
	fx := setupOutcomeFixture(t)
	ctx := context.Background()
	outcomes := store.NewOutcomeStore(fx.f.pool)

	claimed, err := fx.f.claim.Claim(ctx, "worker-a", 10)
	if err != nil {
		t.Fatalf("Claim(): %v", err)
	}
	d := claimed[0]

	status, err := outcomes.Reschedule(ctx, store.AttemptResult{
		DeliveryID: d.ID,
		WorkerID:   "worker-a",
		AttemptNum: d.AttemptCount,
		HTTPStatus: ptr(500),
		ErrorCode:  "network_error",
	}, 30*time.Second)
	if err != nil {
		t.Fatalf("Reschedule(): %v", err)
	}
	if status != "pending" {
		t.Fatalf("reschedule status = %q, want pending", status)
	}

	raw := readDelivery(t, ctx, fx.f.pool, d.ID)
	if raw.Status != "pending" {
		t.Errorf("status = %q, want pending", raw.Status)
	}
	if !raw.IsRetry {
		t.Error("is_retry = false, want true after a failed attempt")
	}
	if raw.LockedBy != nil || raw.LeaseUntil != nil {
		t.Errorf("lease not cleared: locked_by=%v lease_until=%v", raw.LockedBy, raw.LeaseUntil)
	}
	if raw.NextAt.Before(time.Now().Add(25*time.Second)) || raw.NextAt.After(time.Now().Add(35*time.Second)) {
		t.Errorf("next_attempt_at = %v, want ~30s out", raw.NextAt)
	}

	// The delivery is now a retry: the fair claim orders it after fresh
	// work. Elapse the retry delay, then re-claim.
	if _, err := fx.f.pool.Exec(ctx, `UPDATE deliveries SET next_attempt_at = now() WHERE id = $1`, d.ID); err != nil {
		t.Fatalf("elapse retry delay: %v", err)
	}
	reclaimed, err := fx.f.claim.Claim(ctx, "worker-b", 10)
	if err != nil {
		t.Fatalf("re-Claim(): %v", err)
	}
	if len(reclaimed) != 1 || reclaimed[0].ID != d.ID {
		t.Fatalf("re-claim = %+v, want %s", reclaimed, d.ID)
	}
	if !reclaimed[0].IsRetry {
		t.Error("re-claimed delivery IsRetry = false, want true")
	}
	if reclaimed[0].AttemptCount != 2 {
		t.Errorf("re-claim AttemptCount = %d, want 2", reclaimed[0].AttemptCount)
	}

	// Exhausted delivery: attempt_count already equals max_attempts, so the
	// reschedule dead-letters instead of requeueing (a pending exhausted row
	// would be unclaimable and unreapable forever).
	if _, err := fx.f.pool.Exec(ctx, `UPDATE deliveries SET attempt_count = max_attempts WHERE id = $1`, d.ID); err != nil {
		t.Fatalf("set attempt_count: %v", err)
	}
	status, err = outcomes.Reschedule(ctx, store.AttemptResult{
		DeliveryID: d.ID,
		WorkerID:   "worker-b",
		AttemptNum: reclaimed[0].AttemptCount,
		HTTPStatus: ptr(503),
	}, store.DefaultRetryDelay)
	if err != nil {
		t.Fatalf("Reschedule(exhausted): %v", err)
	}
	if status != "dead_letter" {
		t.Fatalf("exhausted reschedule status = %q, want dead_letter", status)
	}
	raw = readDelivery(t, ctx, fx.f.pool, d.ID)
	if raw.Status != "dead_letter" {
		t.Errorf("status = %q, want dead_letter", raw.Status)
	}
	if raw.AttemptCnt != raw.MaxAttempts {
		t.Errorf("attempt_count = %d, want max_attempts = %d", raw.AttemptCnt, raw.MaxAttempts)
	}

	// An exhausted pending row must never be claimable (the reaper and the
	// reschedule path are the only routes to dead_letter).
	if again, err := fx.f.claim.Claim(ctx, "worker-c", 10); err != nil {
		t.Fatalf("Claim() after dead_letter: %v", err)
	} else if len(again) != 0 {
		t.Fatalf("dead-lettered delivery was claimed again: %+v", again)
	}
}

func TestOutcomeLeaseGuard(t *testing.T) {
	fx := setupOutcomeFixture(t)
	ctx := context.Background()
	outcomes := store.NewOutcomeStore(fx.f.pool)

	// Worker A claims, then stalls past its lease. The reaper requeues, and
	// worker B claims the same delivery.
	claimed, err := fx.f.claim.Claim(ctx, "worker-a", 10)
	if err != nil {
		t.Fatalf("Claim(): %v", err)
	}
	d := claimed[0]
	if _, err := fx.f.pool.Exec(ctx, `
		UPDATE deliveries
		SET status = 'pending', lease_until = NULL, locked_by = NULL
		WHERE id = $1`, d.ID); err != nil {
		t.Fatalf("simulate reaper requeue: %v", err)
	}
	reclaimed, err := fx.f.claim.Claim(ctx, "worker-b", 10)
	if err != nil {
		t.Fatalf("Claim() as worker-b: %v", err)
	}
	if len(reclaimed) != 1 || reclaimed[0].ID != d.ID {
		t.Fatalf("worker-b claim = %+v, want %s", reclaimed, d.ID)
	}

	// A's late outcome must not clobber B's state; the attempt itself is
	// still recorded (it happened).
	if err := outcomes.Complete(ctx, store.AttemptResult{
		DeliveryID: d.ID,
		WorkerID:   "worker-a",
		AttemptNum: d.AttemptCount,
		HTTPStatus: ptr(200),
	}); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("stale Complete(): err = %v, want ErrLeaseLost", err)
	}
	raw := readDelivery(t, ctx, fx.f.pool, d.ID)
	if raw.Status != "processing" || raw.LockedBy == nil || *raw.LockedBy != "worker-b" {
		t.Fatalf("state after stale complete = %q/%v, want processing/worker-b", raw.Status, raw.LockedBy)
	}
	var aAttempts int
	if err := fx.f.pool.QueryRow(ctx, `
		SELECT count(*) FROM delivery_attempts WHERE delivery_id = $1 AND attempt_num = $2`,
		d.ID, d.AttemptCount).Scan(&aAttempts); err != nil {
		t.Fatalf("count stale attempts: %v", err)
	}
	if aAttempts != 1 {
		t.Errorf("stale attempt rows = %d, want 1 (recorded despite the lost lease)", aAttempts)
	}

	// B completes normally.
	if err := outcomes.Complete(ctx, store.AttemptResult{
		DeliveryID: d.ID,
		WorkerID:   "worker-b",
		AttemptNum: reclaimed[0].AttemptCount,
		HTTPStatus: ptr(200),
	}); err != nil {
		t.Fatalf("Complete() as worker-b: %v", err)
	}
	raw = readDelivery(t, ctx, fx.f.pool, d.ID)
	if raw.Status != "delivered" {
		t.Errorf("status = %q, want delivered", raw.Status)
	}
}

func TestOutcomeRelease(t *testing.T) {
	fx := setupOutcomeFixture(t)
	ctx := context.Background()
	outcomes := store.NewOutcomeStore(fx.f.pool)

	// Three claimed deliveries; two are released (graceful shutdown of work
	// that never started), one keeps processing.
	fx.f.ingest(t, "idem-outcome-2")
	fx.f.ingest(t, "idem-outcome-3")
	claimed, err := fx.f.claim.Claim(ctx, "worker-a", 10)
	if err != nil {
		t.Fatalf("Claim(): %v", err)
	}
	if len(claimed) != 3 {
		t.Fatalf("claimed = %d, want 3", len(claimed))
	}
	release := []string{claimed[0].ID, claimed[1].ID}

	n, err := outcomes.Release(ctx, release, "worker-a")
	if err != nil {
		t.Fatalf("Release(): %v", err)
	}
	if n != 2 {
		t.Fatalf("released = %d, want 2", n)
	}
	for _, id := range release {
		raw := readDelivery(t, ctx, fx.f.pool, id)
		if raw.Status != "pending" {
			t.Errorf("released %s status = %q, want pending", id, raw.Status)
		}
		if raw.LockedBy != nil || raw.LeaseUntil != nil {
			t.Errorf("released %s lease not cleared: %v/%v", id, raw.LockedBy, raw.LeaseUntil)
		}
		if raw.AttemptCnt != 0 {
			t.Errorf("released %s attempt_count = %d, want 0 (no attempt was executed)", id, raw.AttemptCnt)
		}
	}
	raw := readDelivery(t, ctx, fx.f.pool, claimed[2].ID)
	if raw.Status != "processing" {
		t.Errorf("unreleased status = %q, want processing", raw.Status)
	}

	// Releasing under a different worker identity touches nothing.
	n, err = outcomes.Release(ctx, []string{claimed[2].ID}, "worker-x")
	if err != nil {
		t.Fatalf("Release() as wrong worker: %v", err)
	}
	if n != 0 {
		t.Fatalf("wrong-worker release affected %d rows, want 0", n)
	}
	raw = readDelivery(t, ctx, fx.f.pool, claimed[2].ID)
	if raw.Status != "processing" {
		t.Errorf("status after wrong-worker release = %q, want processing", raw.Status)
	}
}

func TestReapExpiredLeases(t *testing.T) {
	fx := setupOutcomeFixture(t)
	ctx := context.Background()
	outcomes := store.NewOutcomeStore(fx.f.pool)

	// A crashed worker's lease: claimed, then the lease is in the past.
	claimed, err := fx.f.claim.Claim(ctx, "crashed-worker", 10)
	if err != nil {
		t.Fatalf("Claim(): %v", err)
	}
	d := claimed[0]
	if _, err := fx.f.pool.Exec(ctx, `UPDATE deliveries SET lease_until = now() - interval '1 second' WHERE id = $1`, d.ID); err != nil {
		t.Fatalf("expire lease: %v", err)
	}

	n, err := outcomes.ReapExpiredLeases(ctx)
	if err != nil {
		t.Fatalf("ReapExpiredLeases(): %v", err)
	}
	if n != 1 {
		t.Fatalf("reaped = %d, want 1", n)
	}
	raw := readDelivery(t, ctx, fx.f.pool, d.ID)
	if raw.Status != "pending" {
		t.Errorf("status = %q, want pending", raw.Status)
	}
	if raw.LockedBy != nil || raw.LeaseUntil != nil {
		t.Errorf("lease not cleared: %v/%v", raw.LockedBy, raw.LeaseUntil)
	}
	if raw.NextAt.Before(time.Now()) {
		t.Errorf("next_attempt_at = %v, want a future retry time", raw.NextAt)
	}
	if raw.AttemptCnt != 1 {
		t.Errorf("attempt_count = %d, want 1 (an attempt may have executed)", raw.AttemptCnt)
	}

	// A second reap is a no-op: nothing is left with an expired lease.
	if n, err := outcomes.ReapExpiredLeases(ctx); err != nil || n != 0 {
		t.Fatalf("second reap = (%d, %v), want (0, nil)", n, err)
	}

	// The reaped delivery is claimable by a healthy worker once its retry
	// delay (the reaper's fixed 5s) has elapsed.
	if _, err := fx.f.pool.Exec(ctx, `UPDATE deliveries SET next_attempt_at = now() WHERE id = $1`, d.ID); err != nil {
		t.Fatalf("elapse retry delay: %v", err)
	}
	again, err := fx.f.claim.Claim(ctx, "worker-fresh", 10)
	if err != nil {
		t.Fatalf("re-Claim() after reap: %v", err)
	}
	if len(again) != 1 || again[0].ID != d.ID {
		t.Fatalf("re-claim = %+v, want %s", again, d.ID)
	}
	if again[0].AttemptCount != 2 {
		t.Errorf("re-claim attempt_count = %d, want 2", again[0].AttemptCount)
	}
}

func TestReapExpiredLeasesDeadLettersExhausted(t *testing.T) {
	fx := setupOutcomeFixture(t)
	ctx := context.Background()
	outcomes := store.NewOutcomeStore(fx.f.pool)

	claimed, err := fx.f.claim.Claim(ctx, "crashed-worker", 10)
	if err != nil {
		t.Fatalf("Claim(): %v", err)
	}
	d := claimed[0]
	// The crashed worker had already burned its last attempt.
	if _, err := fx.f.pool.Exec(ctx, `
		UPDATE deliveries SET attempt_count = max_attempts, lease_until = now() - interval '1 second'
		WHERE id = $1`, d.ID); err != nil {
		t.Fatalf("exhaust and expire: %v", err)
	}

	if n, err := outcomes.ReapExpiredLeases(ctx); err != nil || n != 1 {
		t.Fatalf("reap = (%d, %v), want (1, nil)", n, err)
	}
	raw := readDelivery(t, ctx, fx.f.pool, d.ID)
	if raw.Status != "dead_letter" {
		t.Errorf("status = %q, want dead_letter", raw.Status)
	}
}

func TestOpenDeliverySecrets(t *testing.T) {
	setupSchema(t)
	ctx := context.Background()
	pool := mustOpenPool(t)
	env := mustEnvelope(t)
	tenantStore := store.NewTenantStore(pool)
	epStore, err := store.NewEndpointStore(pool, env, clock.RealClock{})
	if err != nil {
		t.Fatalf("NewEndpointStore(): %v", err)
	}

	tenant, _, err := tenantStore.Create(ctx, testTenantName)
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	ep, plaintext, err := epStore.Create(ctx, tenant.ID, store.CreateEndpointInput{
		URL: "https://example.com/secrets",
	})
	if err != nil {
		t.Fatalf("create endpoint: %v", err)
	}

	// The claim carries the sealed columns; OpenDeliverySecrets must open
	// them with the same AAD/grace rules as OpenSecrets.
	var curEnc, prevEnc []byte
	var expiresAt *time.Time
	if err := pool.QueryRow(ctx, `
		SELECT secret_enc, prev_secret_enc, prev_secret_expires_at
		FROM endpoints WHERE id = $1`, ep.ID).Scan(&curEnc, &prevEnc, &expiresAt); err != nil {
		t.Fatalf("read sealed secrets: %v", err)
	}

	secrets, err := epStore.OpenDeliverySecrets(ep.ID, curEnc, prevEnc, expiresAt)
	if err != nil {
		t.Fatalf("OpenDeliverySecrets(): %v", err)
	}
	if secrets.Current != plaintext {
		t.Errorf("Current = %q, want the created plaintext", secrets.Current)
	}
	if secrets.HasPrevious {
		t.Error("HasPrevious = true, want false before any rotation")
	}

	// A wrong endpoint id (wrong AAD) must fail closed, never decrypt.
	if _, err := epStore.OpenDeliverySecrets("00000000-0000-0000-0000-0000000000ff", curEnc, prevEnc, expiresAt); err == nil {
		t.Fatal("OpenDeliverySecrets() with a mismatched endpoint id: expected error")
	}
	if _, err := epStore.OpenDeliverySecrets("not-a-uuid", curEnc, prevEnc, expiresAt); !errors.Is(err, store.ErrInvalidInput) {
		t.Fatalf("OpenDeliverySecrets() with a non-uuid: err = %v, want ErrInvalidInput", err)
	}
}

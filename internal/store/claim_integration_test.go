//go:build integration

// Integration tests for the fair SKIP LOCKED claim (internal/store claim.go)
// against a real Postgres. They run only with `-tags=integration` and
// RELAYD_DATABASE_URL exported (see Makefile test-integration).
package store_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dhjohan/relayd/internal/clock"
	"github.com/dhjohan/relayd/internal/store"
)

// deliveryRef identifies one fan-out delivery row and the endpoint it targets.
type deliveryRef struct {
	endpointID string
	id         string
}

// claimFixture bundles the real stores and a tenant with one-to-many
// endpoints for claim scenarios.
type claimFixture struct {
	pool     *pgxpool.Pool
	tenantID string
	es       *store.EndpointStore
	events   *store.EventStore
	claim    *store.ClaimStore
}

func setupClaimWorkers(t *testing.T) *claimFixture {
	t.Helper()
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
	return &claimFixture{
		pool:     pool,
		tenantID: tenant.ID,
		es:       epStore,
		events:   store.NewEventStore(pool),
		claim:    store.NewClaimStore(pool),
	}
}

func (f *claimFixture) newEndpoint(t *testing.T, name string, maxConcurrency *int) string {
	t.Helper()
	in := store.CreateEndpointInput{URL: "https://example.com/" + name}
	if maxConcurrency != nil {
		in.MaxConcurrency = maxConcurrency
	}
	ep, _, err := f.es.Create(context.Background(), f.tenantID, in)
	if err != nil {
		t.Fatalf("create endpoint %s: %v", name, err)
	}
	return ep.ID
}

// ingest fans one event out to every subscribed endpoint of the tenant and
// returns one deliveryRef per fan-out delivery.
func (f *claimFixture) ingest(t *testing.T, idem string) []deliveryRef {
	t.Helper()
	ctx := context.Background()
	body := `{"order_id":"ord_` + idem + `"}`
	ev, created, err := f.events.Ingest(ctx, f.tenantID, "order.created", idem, ingestPayload(t, body), store.HashPayload([]byte(body)))
	if err != nil {
		t.Fatalf("ingest %s: %v", idem, err)
	}
	if !created {
		t.Fatalf("ingest %s: expected created=true", idem)
	}
	rows, err := f.pool.Query(ctx, `
		SELECT endpoint_id::text, id::text
		FROM deliveries
		WHERE event_id = $1
		ORDER BY endpoint_id::text`, ev.ID)
	if err != nil {
		t.Fatalf("list deliveries for event %s: %v", ev.ID, err)
	}
	defer rows.Close()
	refs := []deliveryRef{}
	for rows.Next() {
		var r deliveryRef
		if err := rows.Scan(&r.endpointID, &r.id); err != nil {
			t.Fatalf("scan delivery ref: %v", err)
		}
		refs = append(refs, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate delivery refs: %v", err)
	}
	return refs
}

type rawDelivery struct {
	Status      string
	LockedBy    *string
	AttemptCnt  int
	LeaseUntil  *time.Time
	NextAt      time.Time
	IsRetry     bool
	MaxAttempts int
}

func readDelivery(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id string) rawDelivery {
	t.Helper()
	var r rawDelivery
	err := pool.QueryRow(ctx, `
		SELECT status, locked_by, attempt_count, lease_until, next_attempt_at, is_retry, max_attempts
		FROM deliveries WHERE id = $1`, id).Scan(
		&r.Status, &r.LockedBy, &r.AttemptCnt, &r.LeaseUntil, &r.NextAt, &r.IsRetry, &r.MaxAttempts,
	)
	if err != nil {
		t.Fatalf("read delivery %s: %v", id, err)
	}
	return r
}

func byEndpoint(refs []deliveryRef) map[string]string {
	out := map[string]string{}
	for _, r := range refs {
		out[r.endpointID] = r.id
	}
	return out
}

func TestClaimHappyPath(t *testing.T) {
	f := setupClaimWorkers(t)
	ctx := context.Background()

	epID := f.newEndpoint(t, "hook", nil)
	refs := f.ingest(t, "idem-claim-happy")
	if len(refs) != 1 || refs[0].endpointID != epID {
		t.Fatalf("deliveries = %+v, want exactly 1 for endpoint %s", refs, epID)
	}
	want := refs[0]

	claimed, err := f.claim.Claim(ctx, "worker-1", 10)
	if err != nil {
		t.Fatalf("Claim(): %v", err)
	}
	if len(claimed) != 1 {
		t.Fatalf("claimed = %d, want 1", len(claimed))
	}
	c := claimed[0]
	if c.ID != want.id {
		t.Errorf("claimed ID = %s, want %s", c.ID, want.id)
	}
	if c.TenantID != f.tenantID {
		t.Errorf("claimed TenantID = %s, want %s", c.TenantID, f.tenantID)
	}
	if c.EndpointID != epID {
		t.Errorf("claimed EndpointID = %s, want %s", c.EndpointID, epID)
	}
	if !webhookIDRe.MatchString(c.WebhookID) {
		t.Errorf("webhook_id = %q, want msg_ + 32 hex", c.WebhookID)
	}
	if c.AttemptCount != 1 {
		t.Errorf("AttemptCount = %d, want 1 (post-increment)", c.AttemptCount)
	}
	if c.MaxAttempts != 8 {
		t.Errorf("MaxAttempts = %d, want 8 (default)", c.MaxAttempts)
	}
	if c.IsRetry {
		t.Error("IsRetry = true, want false for a first attempt")
	}
	if c.NextAttemptAt.IsZero() {
		t.Error("NextAttemptAt = zero, want the due time")
	}
	if c.EndpointURL != "https://example.com/hook" {
		t.Errorf("EndpointURL = %q, want the endpoint url", c.EndpointURL)
	}
	if len(c.SecretEnc) == 0 {
		t.Error("SecretEnc is empty, want the encrypted signing secret")
	}
	if len(c.PrevSecretEnc) != 0 {
		t.Errorf("PrevSecretEnc = %d bytes, want empty (no rotation yet)", len(c.PrevSecretEnc))
	}
	if c.PrevSecretExpiresAt != nil {
		t.Errorf("PrevSecretExpiresAt = %v, want nil (no rotation yet)", c.PrevSecretExpiresAt)
	}

	// The row is now processing with a lease and the worker's identity.
	raw := readDelivery(t, ctx, f.pool, want.id)
	if raw.Status != "processing" {
		t.Errorf("status = %q, want processing", raw.Status)
	}
	if raw.LockedBy == nil || *raw.LockedBy != "worker-1" {
		t.Errorf("locked_by = %v, want worker-1", raw.LockedBy)
	}
	if raw.AttemptCnt != 1 {
		t.Errorf("attempt_count = %d, want 1", raw.AttemptCnt)
	}
	if raw.LeaseUntil == nil {
		t.Fatal("lease_until is nil after claim")
	}
	if delta := time.Until(*raw.LeaseUntil); delta < 25*time.Second || delta > 35*time.Second {
		t.Errorf("lease_until %v in the future, want ~30s", delta)
	}

	// A second claimer takes nothing: the lease is active.
	again, err := f.claim.Claim(ctx, "worker-2", 10)
	if err != nil {
		t.Fatalf("second Claim(): %v", err)
	}
	if len(again) != 0 {
		t.Fatalf("second Claim() = %+v, want empty while lease is active", again)
	}

	// Simulate the reaper re-queueing the delivery once its lease is gone,
	// then claim it again: the attempt number increments and the new worker wins.
	if _, err := f.pool.Exec(ctx, `
		UPDATE deliveries SET status = 'pending', lease_until = NULL, locked_by = NULL
		WHERE id = $1`, want.id); err != nil {
		t.Fatalf("reset delivery: %v", err)
	}
	third, err := f.claim.Claim(ctx, "worker-2", 10)
	if err != nil {
		t.Fatalf("third Claim(): %v", err)
	}
	if len(third) != 1 {
		t.Fatalf("third Claim() = %d, want 1", len(third))
	}
	if third[0].AttemptCount != 2 {
		t.Errorf("third attempt_count = %d, want 2", third[0].AttemptCount)
	}
	raw = readDelivery(t, ctx, f.pool, want.id)
	if raw.LockedBy == nil || *raw.LockedBy != "worker-2" {
		t.Errorf("locked_by = %v, want worker-2", raw.LockedBy)
	}
}

func TestClaimEligibility(t *testing.T) {
	f := setupClaimWorkers(t)
	ctx := context.Background()

	mk := func(name string, in store.CreateEndpointInput) string {
		t.Helper()
		in.URL = "https://example.com/" + name
		ep, _, err := f.es.Create(ctx, f.tenantID, in)
		if err != nil {
			t.Fatalf("create endpoint %s: %v", name, err)
		}
		return ep.ID
	}

	// Endpoints created before the fan-out: fan-out itself skips the disabled
	// and soft-deleted ones, so they cannot produce any delivery.
	disabled := mk("disabled", store.CreateEndpointInput{Enabled: ptr(false)})
	deleted := mk("deleted", store.CreateEndpointInput{})
	if err := f.es.Delete(ctx, f.tenantID, deleted); err != nil {
		t.Fatalf("delete endpoint: %v", err)
	}
	disabledOrDeleted := map[string]bool{}
	disabledOrDeleted[disabled] = true
	disabledOrDeleted[deleted] = true

	// Endpoints that do get deliveries: the plain eligible one and the circuit
	// states under test. All enabled and not deleted at ingest time.
	el := mk("eligible", store.CreateEndpointInput{})
	openFuture := mk("open-future", store.CreateEndpointInput{})
	openPast := mk("open-past", store.CreateEndpointInput{})
	halfOpenActive := mk("half-open-active", store.CreateEndpointInput{})
	halfOpenExpired := mk("half-open-expired", store.CreateEndpointInput{})
	notDue := mk("not-due", store.CreateEndpointInput{})
	exhausted := mk("exhausted", store.CreateEndpointInput{})

	future := time.Now().Add(time.Hour).UTC()
	past := time.Now().Add(-time.Hour).UTC()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := f.pool.Exec(ctx, query, args...); err != nil {
			t.Fatalf("setup circuit state: %v", err)
		}
	}
	exec(`UPDATE endpoints SET circuit_state = 'open', circuit_open_until = $1 WHERE id = $2`, future, openFuture)
	exec(`UPDATE endpoints SET circuit_state = 'open', circuit_open_until = $1 WHERE id = $2`, past, openPast)
	exec(`UPDATE endpoints SET circuit_state = 'half_open', half_open_until = $1 WHERE id = $2`, future, halfOpenActive)
	exec(`UPDATE endpoints SET circuit_state = 'half_open', half_open_until = $1 WHERE id = $2`, past, halfOpenExpired)

	refs := f.ingest(t, "idem-claim-eligibility")
	byEp := byEndpoint(refs)
	if len(byEp) != 7 {
		t.Fatalf("deliveries = %d, want 7 (one per delivery-bearing endpoint): %+v", len(byEp), refs)
	}
	// Two delivery-level excludes: a not-yet-due delivery and an exhausted one.
	exec(`UPDATE deliveries SET next_attempt_at = now() + interval '1 hour' WHERE id = $1`, byEp[notDue])
	exec(`UPDATE deliveries SET attempt_count = max_attempts WHERE id = $1`, byEp[exhausted])

	claimed, err := f.claim.Claim(ctx, "worker-test", 20)
	if err != nil {
		t.Fatalf("Claim(): %v", err)
	}
	got := map[string]string{} // endpointID -> delivery id
	for _, c := range claimed {
		got[c.EndpointID] = c.ID
	}

	// Claimed: the plain eligible endpoint, an open endpoint past its cooldown,
	// and a half_open endpoint whose probe lease expired.
	wantClaimed := map[string]bool{
		el:              true,
		openPast:        true,
		halfOpenExpired: true,
	}
	for epID, want := range wantClaimed {
		_, gotIt := got[epID]
		if gotIt != want {
			t.Errorf("endpoint %s claimed = %v, want %v", epID, gotIt, want)
		}
	}
	// Never claimed: the two circuit-blocked states, a not-yet-due delivery,
	// and an exhausted delivery (and, by construction, disabled/deleted).
	neverClaimed := map[string]string{
		openFuture:     byEp[openFuture],
		halfOpenActive: byEp[halfOpenActive],
		notDue:         byEp[notDue],
		exhausted:      byEp[exhausted],
	}
	if _, gotIt := got[openFuture]; gotIt {
		t.Errorf("open endpoint (cooldown active) was claimed")
	}
	if _, gotIt := got[halfOpenActive]; gotIt {
		t.Errorf("half_open endpoint (probe in flight) was claimed")
	}
	if _, gotIt := got[notDue]; gotIt {
		t.Errorf("not-yet-due delivery was claimed")
	}
	if _, gotIt := got[exhausted]; gotIt {
		t.Errorf("exhausted delivery was claimed")
	}
	for epID, deliveryID := range neverClaimed {
		raw := readDelivery(t, ctx, f.pool, deliveryID)
		if raw.Status != "pending" {
			t.Errorf("endpoint %s: status = %q, want pending", epID, raw.Status)
		}
		if raw.LockedBy != nil {
			t.Errorf("endpoint %s: locked_by = %v, want nil", epID, *raw.LockedBy)
		}
	}
	// The disabled/deleted endpoints got no delivery at all (fan-out skips).
	for epID := range disabledOrDeleted {
		if _, gotIt := got[epID]; gotIt {
			t.Errorf("endpoint %s was claimed despite being disabled or deleted", epID)
		}
	}
	// Claimed rows are processing, owned by the claiming worker.
	for _, c := range claimed {
		raw := readDelivery(t, ctx, f.pool, c.ID)
		if raw.Status != "processing" {
			t.Errorf("claimed row %s status = %q, want processing", c.ID, raw.Status)
		}
		if raw.LockedBy == nil || *raw.LockedBy != "worker-test" {
			t.Errorf("claimed row %s locked_by = %v, want worker-test", c.ID, raw.LockedBy)
		}
	}
}

func TestClaimRoundRobinAcrossEndpoints(t *testing.T) {
	f := setupClaimWorkers(t)
	ctx := context.Background()

	// max_concurrency 10 is far above the per-round claim (4), so the cap never
	// binds — this measures round-robin interleaving, not the cap.
	epA := f.newEndpoint(t, "aa", ptr(10))
	epB := f.newEndpoint(t, "bb", ptr(10))
	for i := 0; i < 10; i++ {
		f.ingest(t, fmt.Sprintf("idem-rr-%d", i))
	}

	totalClaimed := 0
	for round := 1; round <= 5; round++ {
		claimed, err := f.claim.Claim(ctx, "worker-rr", 4)
		if err != nil {
			t.Fatalf("round %d Claim(): %v", round, err)
		}
		perEndpoint := map[string]int{}
		for _, c := range claimed {
			perEndpoint[c.EndpointID]++
		}
		if len(claimed) != 4 {
			t.Fatalf("round %d: claimed = %d, want 4 (per-endpoint %v)", round, len(claimed), perEndpoint)
		}
		if perEndpoint[epA] != 2 || perEndpoint[epB] != 2 {
			t.Fatalf("round %d: per-endpoint = %v, want 2 per endpoint", round, perEndpoint)
		}
		totalClaimed += len(claimed)
	}
	if totalClaimed != 20 {
		t.Fatalf("total claimed = %d, want 20", totalClaimed)
	}
	final, err := f.claim.Claim(ctx, "worker-rr", 4)
	if err != nil {
		t.Fatalf("final Claim(): %v", err)
	}
	if len(final) != 0 {
		t.Fatalf("final Claim() = %+v, want empty (all claimed)", final)
	}
}

func TestClaimRetryPriorityWithinEndpoint(t *testing.T) {
	f := setupClaimWorkers(t)
	ctx := context.Background()

	// Endpoint A: cap of 2; 2 fresh deliveries and 2 retries — fresh must
	// win the two slots even though the retries are more due.
	epA := f.newEndpoint(t, "priority-a", ptr(2))
	// Endpoint B: plenty of cap; 4 fresh deliveries.
	epB := f.newEndpoint(t, "priority-b", nil)

	var refs []deliveryRef
	for i := 0; i < 4; i++ {
		refs = append(refs, f.ingest(t, fmt.Sprintf("idem-prio-%d", i))...)
	}
	if len(refs) != 8 {
		t.Fatalf("deliveries = %d, want 8", len(refs))
	}

	aDeliveries := []string{}
	for _, r := range refs {
		if r.endpointID == epA {
			aDeliveries = append(aDeliveries, r.id)
		}
	}
	if len(aDeliveries) != 4 {
		t.Fatalf("endpoint A deliveries = %d, want 4", len(aDeliveries))
	}
	// Mark the two latest deliveries as retries — older due times but later
	// is_retry is ignored in favor of fresh traffic (is_retry ASC).
	for _, retryID := range aDeliveries[2:] {
		if _, err := f.pool.Exec(ctx, `
			UPDATE deliveries SET is_retry = true, next_attempt_at = now() - interval '1 minute' WHERE id = $1`, retryID); err != nil {
			t.Fatalf("mark retry %s: %v", retryID, err)
		}
	}

	claimed, err := f.claim.Claim(ctx, "worker-prio", 20)
	if err != nil {
		t.Fatalf("Claim(): %v", err)
	}
	aClaimed := 0
	bClaimed := 0
	for _, c := range claimed {
		switch c.EndpointID {
		case epA:
			aClaimed++
			if c.IsRetry {
				t.Errorf("endpoint A: claimed retry delivery %s — fresh traffic must win", c.ID)
			}
		case epB:
			bClaimed++
		}
	}
	if aClaimed != 2 || bClaimed != 4 {
		t.Fatalf("claimed = A:%d B:%d, want A:2 B:4", aClaimed, bClaimed)
	}

	// Simulate endpoint A's two fresh deliveries completing (reaper-style
	// requeue does not apply — the delivery succeeded). The two retries become
	// claimable.
	for _, id := range aDeliveries[:2] {
		if _, err := f.pool.Exec(ctx, `
			UPDATE deliveries SET status = 'delivered', delivered_at = now(), lease_until = NULL, locked_by = NULL WHERE id = $1`, id); err != nil {
			t.Fatalf("complete %s: %v", id, err)
		}
	}
	claimed2, err := f.claim.Claim(ctx, "worker-prio", 20)
	if err != nil {
		t.Fatalf("second Claim(): %v", err)
	}
	if len(claimed2) != 2 {
		t.Fatalf("second Claim() = %d, want 2 (the retries)", len(claimed2))
	}
	for _, c := range claimed2 {
		if c.EndpointID != epA || !c.IsRetry {
			t.Errorf("second claim = %+v, want the two retries on endpoint A", c)
		}
	}
}

func TestClaimConcurrentWorkersNoDoubleClaim(t *testing.T) {
	f := setupClaimWorkers(t)
	ctx := context.Background()

	eps := []string{"conc-a", "conc-b"}
	for _, name := range eps {
		f.newEndpoint(t, name, ptr(100))
	}
	const events = 30
	for i := 0; i < events; i++ {
		f.ingest(t, fmt.Sprintf("idem-conc-%d", i))
	}
	const want = 2 * events

	type workerResult struct {
		workerID string
		ids      []string
		err      error
	}
	results := make(chan workerResult, 3)
	deadline := time.Now().Add(2 * time.Minute)
	for w := 1; w <= 3; w++ {
		go func(workerID string) {
			ids := []string{}
			for {
				if time.Now().After(deadline) {
					results <- workerResult{workerID, ids, errors.New("deadline exceeded")}
					return
				}
				claimed, err := f.claim.Claim(ctx, workerID, 30)
				if err != nil {
					results <- workerResult{workerID, ids, err}
					return
				}
				if len(claimed) == 0 {
					results <- workerResult{workerID, ids, nil}
					return
				}
				for _, c := range claimed {
					ids = append(ids, c.ID)
				}
			}
		}(fmt.Sprintf("worker-%d", w))
	}
	resultsMap := map[string]string{} // delivery id -> worker that claimed it
	for w := 1; w <= 3; w++ {
		r := <-results
		if r.err != nil {
			t.Errorf("worker %s: %v", r.workerID, r.err)
		}
		for _, id := range r.ids {
			if prev, dup := resultsMap[id]; dup {
				t.Errorf("delivery %s claimed by both %s and %s", id, prev, r.workerID)
			}
			resultsMap[id] = r.workerID
		}
	}

	if len(resultsMap) != want {
		t.Fatalf("unique claimed = %d, want %d", len(resultsMap), want)
	}
	for id, workerID := range resultsMap {
		raw := readDelivery(t, ctx, f.pool, id)
		if raw.Status != "processing" {
			t.Errorf("delivery %s status = %q, want processing", id, raw.Status)
		}
		if raw.LockedBy == nil || *raw.LockedBy != workerID {
			t.Errorf("delivery %s locked_by = %v, want %s", id, raw.LockedBy, workerID)
		}
		if raw.AttemptCnt != 1 {
			t.Errorf("delivery %s attempt_count = %d, want 1", id, raw.AttemptCnt)
		}
	}
}

func TestClaimSkipsLockedRows(t *testing.T) {
	f := setupClaimWorkers(t)
	ctx := context.Background()

	f.newEndpoint(t, "skip-hook", nil)
	refs1 := f.ingest(t, "idem-claim-skip-a")
	refs2 := f.ingest(t, "idem-claim-skip-b")
	if len(refs1) != 1 || len(refs2) != 1 {
		t.Fatalf("fan-out = %+v, %+v, want one delivery each", refs1, refs2)
	}
	lockedID := refs1[0].id
	freeID := refs2[0].id

	// A long-lived transaction holds a row lock on the first delivery. The
	// claim must skip that row rather than wait on it.
	conn, err := f.pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire conn: %v", err)
	}
	defer conn.Release()
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	var retID string
	if err := tx.QueryRow(ctx, `SELECT id::text FROM deliveries WHERE id = $1 FOR UPDATE`, lockedID).Scan(&retID); err != nil {
		t.Fatalf("lock delivery %s: %v", lockedID, err)
	}
	if retID != lockedID {
		t.Fatalf("locked id = %s, want %s", retID, lockedID)
	}
	start := time.Now()
	claimed, err := f.claim.Claim(ctx, "worker-b", 10)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Claim() blocked or failed while the row was locked: %v", err)
	}
	if elapsed > 3*time.Second {
		t.Fatalf("Claim() took %v — SKIP LOCKED is not skipping", elapsed)
	}
	if len(claimed) != 1 || claimed[0].ID != freeID {
		t.Fatalf("Claim() = %+v, want only the unlocked delivery %s", claimed, freeID)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("rollback: %v", err)
	}

	// Once the lock is released, the previously held row becomes claimable.
	again, err := f.claim.Claim(ctx, "worker-c", 10)
	if err != nil {
		t.Fatalf("post-rollback Claim(): %v", err)
	}
	found := false
	for _, c := range again {
		if c.ID == lockedID {
			found = true
		}
	}
	if !found {
		t.Errorf("post-rollback Claim() did not return the previously locked delivery %s (got %+v)", lockedID, again)
	}
}

func TestClaimBatchLimit(t *testing.T) {
	f := setupClaimWorkers(t)
	ctx := context.Background()

	f.newEndpoint(t, "batch-hook", nil)
	for i := 0; i < 3; i++ {
		f.ingest(t, fmt.Sprintf("idem-batch-%d", i))
	}

	// The batch limit is respected.
	two, err := f.claim.Claim(ctx, "worker-batch", 2)
	if err != nil {
		t.Fatalf("Claim(limit=2): %v", err)
	}
	if len(two) != 2 {
		t.Fatalf("Claim(limit=2) = %d, want 2", len(two))
	}
	// One delivery left: invalid limits must not fail — they either fall back
	// to the default batch or get clamped, and both are valid.
	for _, limit := range []int{0, -1, 1000} {
		got, err := f.claim.Claim(ctx, "worker-batch", limit)
		if err != nil {
			t.Fatalf("Claim(limit=%d): %v", limit, err)
		}
		if len(got) > 1 {
			t.Errorf("Claim(limit=%d) claimed %d, want at most 1 (one delivery left)", limit, len(got))
		}
	}
}

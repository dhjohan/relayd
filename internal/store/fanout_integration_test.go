//go:build integration

// Integration tests for transactional event fan-out and the tenant-scoped
// delivery/attempt read stores against a real Postgres.
//
// Run only with `-tags=integration` and RELAYD_DATABASE_URL exported.
package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"regexp"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dhjohan/relayd/internal/clock"
	"github.com/dhjohan/relayd/internal/store"
)

var webhookIDRe = regexp.MustCompile(`^msg_[0-9a-f]{32}$`)

func ingestPayload(t *testing.T, body string) json.RawMessage {
	t.Helper()
	var raw json.RawMessage
	if err := json.Unmarshal([]byte(body), &raw); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	return raw
}

func countDeliveriesForEvent(t *testing.T, pool *pgxpool.Pool, eventID string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM deliveries WHERE event_id = $1`, eventID).Scan(&n); err != nil {
		t.Fatalf("count deliveries for event: %v", err)
	}
	return n
}

func TestEventFanOutSubscriptions(t *testing.T) {
	setupSchema(t)
	ctx := context.Background()
	pool := mustOpenPool(t)

	env := mustEnvelope(t)
	tenantStore := store.NewTenantStore(pool)
	epStore, err := store.NewEndpointStore(pool, env, clock.RealClock{})
	if err != nil {
		t.Fatalf("NewEndpointStore(): %v", err)
	}
	eventStore := store.NewEventStore(pool)

	tenant, _, err := tenantStore.Create(ctx, testTenantName)
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}

	createEP := func(name string, eventTypes []string, enabled *bool) string {
		t.Helper()
		in := store.CreateEndpointInput{
			URL:        "https://example.com/" + name,
			EventTypes: eventTypes,
		}
		if enabled != nil {
			in.Enabled = enabled
		}
		ep, _, err := epStore.Create(ctx, tenant.ID, in)
		if err != nil {
			t.Fatalf("create endpoint %s: %v", name, err)
		}
		return ep.ID
	}

	subscribed := createEP("sub", []string{"order.created"}, nil)
	wildcard := createEP("wild", nil, nil)
	otherType := createEP("other", []string{"payment.created"}, nil)
	disabled := createEP("disabled", []string{"order.created"}, ptr(false))
	deleted := createEP("deleted", []string{"order.created"}, nil)
	if err := epStore.Delete(ctx, tenant.ID, deleted); err != nil {
		t.Fatalf("soft-delete endpoint: %v", err)
	}

	body := `{"order_id":"ord_fanout_1"}`
	payload := ingestPayload(t, body)
	payloadHash := store.HashPayload([]byte(body))

	ev, created, err := eventStore.Ingest(ctx, tenant.ID, "order.created", "idem-fanout-1", payload, payloadHash)
	if err != nil {
		t.Fatalf("Ingest(): %v", err)
	}
	if !created {
		t.Fatal("expected created=true for a new event")
	}

	// Exactly the subscribed and wildcard endpoints receive a delivery.
	rows, err := pool.Query(ctx, `
		SELECT endpoint_id::text, webhook_id, status
		FROM deliveries
		WHERE event_id = $1
		ORDER BY endpoint_id::text`, ev.ID)
	if err != nil {
		t.Fatalf("query deliveries: %v", err)
	}
	defer rows.Close()

	got := map[string]string{} // endpoint_id -> webhook_id
	for rows.Next() {
		var epID, webhookID, status string
		if err := rows.Scan(&epID, &webhookID, &status); err != nil {
			t.Fatalf("scan delivery: %v", err)
		}
		if _, dup := got[epID]; dup {
			t.Fatalf("duplicate delivery for endpoint %s", epID)
		}
		got[epID] = webhookID
		if status != "pending" {
			t.Fatalf("endpoint %s status = %q, want pending", epID, status)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate deliveries: %v", err)
	}

	if len(got) != 2 {
		t.Fatalf("deliveries = %d, want 2 (subscribed + wildcard): %+v", len(got), got)
	}
	if _, ok := got[subscribed]; !ok {
		t.Fatalf("subscribed endpoint %s missing from deliveries: %+v", subscribed, got)
	}
	if _, ok := got[wildcard]; !ok {
		t.Fatalf("wildcard endpoint %s missing from deliveries: %+v", wildcard, got)
	}
	for _, skipped := range []string{otherType, disabled, deleted} {
		if _, ok := got[skipped]; ok {
			t.Fatalf("endpoint %s must not receive a delivery", skipped)
		}
	}

	// webhook_id is dot-free, msg_ + 32 hex, and unique per delivery.
	seen := map[string]bool{}
	for epID, webhookID := range got {
		if !webhookIDRe.MatchString(webhookID) {
			t.Fatalf("endpoint %s webhook_id = %q, want msg_ + 32 hex", epID, webhookID)
		}
		if seen[webhookID] {
			t.Fatalf("webhook_id %q reused across deliveries", webhookID)
		}
		seen[webhookID] = true
	}

	// Idempotent replay: same key + same payload returns the event and
	// creates no additional deliveries.
	replay, createdReplay, err := eventStore.Ingest(ctx, tenant.ID, "order.created", "idem-fanout-1", payload, payloadHash)
	if err != nil {
		t.Fatalf("replay Ingest(): %v", err)
	}
	if createdReplay {
		t.Fatal("expected created=false on idempotent replay")
	}
	if replay.ID != ev.ID {
		t.Fatalf("replay id = %q, want %q", replay.ID, ev.ID)
	}
	if n := countDeliveriesForEvent(t, pool, ev.ID); n != 2 {
		t.Fatalf("deliveries after replay = %d, want 2", n)
	}
}

func TestFanOutKeysetPaginationTiedTimestamps(t *testing.T) {
	setupSchema(t)
	ctx := context.Background()
	pool := mustOpenPool(t)

	env := mustEnvelope(t)
	tenantStore := store.NewTenantStore(pool)
	epStore, err := store.NewEndpointStore(pool, env, clock.RealClock{})
	if err != nil {
		t.Fatalf("NewEndpointStore(): %v", err)
	}
	eventStore := store.NewEventStore(pool)
	deliveryStore := store.NewDeliveryStore(pool)

	tenant, _, err := tenantStore.Create(ctx, testTenantName)
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}

	// Five wildcard endpoints all fan out into one transaction, so every
	// delivery shares the same created_at: the ideal tied-timestamp keyset
	// case where (created_at DESC, id DESC) must not skip or repeat rows.
	const n = 5
	for i := 0; i < n; i++ {
		_, _, err := epStore.Create(ctx, tenant.ID, store.CreateEndpointInput{
			URL: "https://example.com/tied/" + string(rune('a'+i)),
		})
		if err != nil {
			t.Fatalf("create endpoint %d: %v", i, err)
		}
	}

	body := `{"order_id":"ord_tied"}`
	payload := ingestPayload(t, body)
	ev, created, err := eventStore.Ingest(ctx, tenant.ID, "order.created", "idem-tied-1", payload, store.HashPayload([]byte(body)))
	if err != nil {
		t.Fatalf("Ingest(): %v", err)
	}
	if !created {
		t.Fatal("expected created=true")
	}
	if count := countDeliveriesForEvent(t, pool, ev.ID); count != n {
		t.Fatalf("deliveries = %d, want %d", count, n)
	}

	// Page through with limit=2 and verify every delivery appears exactly
	// once, in (created_at DESC, id DESC) order.
	seen := map[string]bool{}
	var cursor *store.EndpointCursor
	pages := 0
	for {
		pages++
		if pages > n {
			t.Fatal("pagination did not terminate")
		}
		items, next, err := deliveryStore.List(ctx, tenant.ID, 2, cursor)
		if err != nil {
			t.Fatalf("List(): %v", err)
		}
		if len(items) == 0 {
			if next != nil {
				t.Fatal("empty page with a next cursor")
			}
			break
		}
		for i, d := range items {
			if seen[d.ID] {
				t.Fatalf("delivery %s repeated across pages", d.ID)
			}
			seen[d.ID] = true
			if i > 0 {
				prev := items[i-1]
				if prev.CreatedAt.Before(d.CreatedAt) ||
					(prev.CreatedAt.Equal(d.CreatedAt) && prev.ID < d.ID) {
					t.Fatalf("page not in (created_at DESC, id DESC) order: %s then %s", prev.ID, d.ID)
				}
			}
		}
		cursor = next
		if next == nil {
			break
		}
	}
	if len(seen) != n {
		t.Fatalf("paged %d deliveries, want %d", len(seen), n)
	}
}

func TestDeliveryReadStoresIntegration(t *testing.T) {
	setupSchema(t)
	ctx := context.Background()
	pool := mustOpenPool(t)

	env := mustEnvelope(t)
	tenantStore := store.NewTenantStore(pool)
	epStore, err := store.NewEndpointStore(pool, env, clock.RealClock{})
	if err != nil {
		t.Fatalf("NewEndpointStore(): %v", err)
	}
	eventStore := store.NewEventStore(pool)
	deliveryStore := store.NewDeliveryStore(pool)

	tenant, _, err := tenantStore.Create(ctx, testTenantName)
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	otherTenant, _, err := tenantStore.Create(ctx, testTenant2)
	if err != nil {
		t.Fatalf("create second tenant: %v", err)
	}

	_, _, err = epStore.Create(ctx, tenant.ID, store.CreateEndpointInput{
		URL: "https://example.com/read",
	})
	if err != nil {
		t.Fatalf("create endpoint: %v", err)
	}

	body := `{"order_id":"ord_read","note":"sensitive"}`
	payload := ingestPayload(t, body)
	ev, created, err := eventStore.Ingest(ctx, tenant.ID, "order.created", "idem-read-1", payload, store.HashPayload([]byte(body)))
	if err != nil {
		t.Fatalf("Ingest(): %v", err)
	}
	if !created {
		t.Fatal("expected created=true")
	}

	// Event detail carries the payload back. Postgres jsonb normalizes key
	// order and whitespace, so compare decoded JSON values, not raw bytes.
	detail, err := eventStore.Get(ctx, tenant.ID, ev.ID)
	if err != nil {
		t.Fatalf("Get(): %v", err)
	}
	var wantVal, gotVal any
	if err := json.Unmarshal(payload, &wantVal); err != nil {
		t.Fatalf("unmarshal expected payload: %v", err)
	}
	if err := json.Unmarshal(detail.Payload, &gotVal); err != nil {
		t.Fatalf("unmarshal stored payload: %v", err)
	}
	if !reflect.DeepEqual(wantVal, gotVal) {
		t.Fatalf("payload = %s, want %s", detail.Payload, payload)
	}

	// Event list is tenant-scoped and keyset-ordered.
	events, next, err := eventStore.List(ctx, tenant.ID, 10, nil)
	if err != nil {
		t.Fatalf("List events(): %v", err)
	}
	if len(events) != 1 || events[0].ID != ev.ID {
		t.Fatalf("events = %+v, want only %s", events, ev.ID)
	}
	if next != nil {
		t.Fatal("unexpected next cursor")
	}

	// Deliveries for the event.
	dels, _, err := deliveryStore.ListByEvent(ctx, tenant.ID, ev.ID, 10, nil)
	if err != nil {
		t.Fatalf("ListByEvent(): %v", err)
	}
	if len(dels) != 1 {
		t.Fatalf("deliveries = %d, want 1", len(dels))
	}
	did := dels[0].ID

	// Attempts: seed three rows out of order; the store must return them
	// ordered by attempt_num ASC.
	for _, num := range []int{3, 1, 2} {
		_, err := pool.Exec(ctx, `
			INSERT INTO delivery_attempts (delivery_id, attempt_num, http_status, error_code, response_snippet, latency_ms)
			VALUES ($1, $2, $3, $4, $5, $6)`,
			did, num, 200, "", "ok", 42)
		if err != nil {
			t.Fatalf("seed attempt %d: %v", num, err)
		}
	}
	attempts, err := deliveryStore.ListAttempts(ctx, tenant.ID, did)
	if err != nil {
		t.Fatalf("ListAttempts(): %v", err)
	}
	if len(attempts) != 3 {
		t.Fatalf("attempts = %d, want 3", len(attempts))
	}
	for i, a := range attempts {
		if a.AttemptNum != i+1 {
			t.Fatalf("attempt %d has attempt_num = %d, want %d", i, a.AttemptNum, i+1)
		}
		if a.HTTPStatus == nil || *a.HTTPStatus != 200 {
			t.Fatalf("attempt %d http_status = %v, want 200", i, a.HTTPStatus)
		}
	}

	// A delivery with no attempts returns an empty slice, not an error.
	otherBody := `{"order_id":"ord_no_attempts"}`
	otherEv, _, err := eventStore.Ingest(ctx, tenant.ID, "order.created", "idem-read-2", ingestPayload(t, otherBody), store.HashPayload([]byte(otherBody)))
	if err != nil {
		t.Fatalf("second Ingest(): %v", err)
	}
	otherDels, _, err := deliveryStore.ListByEvent(ctx, tenant.ID, otherEv.ID, 10, nil)
	if err != nil {
		t.Fatalf("ListByEvent second: %v", err)
	}
	if len(otherDels) != 1 {
		t.Fatalf("second deliveries = %d, want 1", len(otherDels))
	}
	emptyAttempts, err := deliveryStore.ListAttempts(ctx, tenant.ID, otherDels[0].ID)
	if err != nil {
		t.Fatalf("ListAttempts empty: %v", err)
	}
	if len(emptyAttempts) != 0 {
		t.Fatalf("expected no attempts, got %+v", emptyAttempts)
	}

	// Cross-tenant and unknown ids are ErrNotFound, never empty success.
	if _, err := eventStore.Get(ctx, otherTenant.ID, ev.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("cross-tenant Get(): err = %v, want ErrNotFound", err)
	}
	if _, _, err := eventStore.List(ctx, otherTenant.ID, 10, nil); err != nil {
		t.Fatalf("other tenant List(): %v", err)
	}
	if _, _, err := deliveryStore.ListByEvent(ctx, otherTenant.ID, ev.ID, 10, nil); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("cross-tenant ListByEvent(): err = %v, want ErrNotFound", err)
	}
	if _, err := deliveryStore.ListAttempts(ctx, otherTenant.ID, did); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("cross-tenant ListAttempts(): err = %v, want ErrNotFound", err)
	}
	if _, err := deliveryStore.ListAttempts(ctx, tenant.ID, "00000000-0000-0000-0000-0000000000ff"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("unknown delivery ListAttempts(): err = %v, want ErrNotFound", err)
	}
	if _, _, err := deliveryStore.ListByEvent(ctx, tenant.ID, "00000000-0000-0000-0000-0000000000ff", 10, nil); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("unknown event ListByEvent(): err = %v, want ErrNotFound", err)
	}
}

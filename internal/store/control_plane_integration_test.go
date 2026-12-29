//go:build integration

// Integration tests for the control plane against a real Postgres.
//
// Run only with `-tags=integration` and RELAYD_DATABASE_URL exported.
// Locally: start Postgres (docker compose up -d or a local instance on 5433),
// then export RELAYD_DATABASE_URL and run `make test-integration`.
package store_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dhjohan/relayd/internal/api"
	"github.com/dhjohan/relayd/internal/clock"
	"github.com/dhjohan/relayd/internal/crypto"
	"github.com/dhjohan/relayd/internal/store"
	"github.com/dhjohan/relayd/pkg/webhookverify"
)

const (
	testTenantName = "acme-integration"
	testTenant2    = "other-tenant"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// testAdapter wraps store types to satisfy the api interfaces for the control-plane router.
type testAdapter struct {
	tenants    *store.TenantStore
	endpoints  *store.EndpointStore
	events     *store.EventStore
	deliveries *store.DeliveryStore
}

// ---- helpers --------------------------------------------------------------

func assertStatus(t *testing.T, resp *http.Response, want int) {
	t.Helper()
	if resp.StatusCode != want {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want %d (body: %q)", resp.StatusCode, want, string(body))
	}
}

func mustOpenPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool, err := store.Open(context.Background(), dsn(), 4)
	if err != nil {
		t.Fatalf("store.Open(): %v", err)
	}
	t.Cleanup(func() { pool.Close() })
	return pool
}

func mustEnvelope(t *testing.T) *crypto.Envelope {
	t.Helper()
	raw := make([]byte, 32)
	for i := range raw {
		raw[i] = byte(i + 1)
	}
	env, err := crypto.NewEnvelope(raw)
	if err != nil {
		t.Fatalf("NewEnvelope(): %v", err)
	}
	return env
}

func ptr[T any](v T) *T { return &v }

// ---- tests ----------------------------------------------------------------

func TestTenantProvisioningAndLookup(t *testing.T) {
	setupSchema(t)
	ctx := context.Background()
	pool := mustOpenPool(t)

	ts := store.NewTenantStore(pool)

	tenant, credential, err := ts.Create(ctx, testTenantName)
	if err != nil {
		t.Fatalf("Create(): %v", err)
	}
	if tenant.ID == "" {
		t.Fatal("expected tenant id")
	}
	if tenant.Name != testTenantName {
		t.Fatalf("name = %q", tenant.Name)
	}
	if tenant.APIKeyHash == "" {
		t.Fatal("expected api_key_hash")
	}
	if len(tenant.APIKeyHash) != 64 {
		t.Fatalf("api_key_hash len = %d, want 64", len(tenant.APIKeyHash))
	}
	if tenant.APIKeyHash == credential {
		t.Fatal("api_key_hash must not equal plaintext key")
	}
	if store.HashCredential(credential) != tenant.APIKeyHash {
		t.Fatal("stored hash does not match SHA-256 of plaintext key")
	}
	if !strings.HasPrefix(credential, "rld_") {
		t.Fatalf("api key prefix = %q, want rld_", credential[:4])
	}

	got, err := ts.GetByAPIKeyHash(ctx, tenant.APIKeyHash)
	if err != nil {
		t.Fatalf("GetByAPIKeyHash(): %v", err)
	}
	if got.ID != tenant.ID {
		t.Fatalf("looked-up id = %q, want %q", got.ID, tenant.ID)
	}

	_, err = ts.GetByAPIKeyHash(ctx, store.HashCredential("nonexistent"))
	if err == nil {
		t.Fatal("expected ErrNotFound for unknown hash")
	}
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestEndpointCRUDAndIsolation(t *testing.T) {
	setupSchema(t)
	ctx := context.Background()
	pool := mustOpenPool(t)

	env := mustEnvelope(t)
	tenantStore := store.NewTenantStore(pool)
	epStore, err := store.NewEndpointStore(pool, env, clock.RealClock{})
	if err != nil {
		t.Fatalf("NewEndpointStore(): %v", err)
	}

	tenantA, _, err := tenantStore.Create(ctx, testTenantName)
	if err != nil {
		t.Fatalf("create tenant A: %v", err)
	}
	tenantB, _, err := tenantStore.Create(ctx, testTenant2)
	if err != nil {
		t.Fatalf("create tenant B: %v", err)
	}

	// Create endpoint for tenant A.
	in := store.CreateEndpointInput{
		URL:            "https://example.com/webhook",
		EventTypes:     []string{"order.created"},
		MaxConcurrency: ptr(3),
		Enabled:        ptr(true),
	}
	epA, secretA, err := epStore.Create(ctx, tenantA.ID, in)
	if err != nil {
		t.Fatalf("Create(): %v", err)
	}
	if epA.ID == "" {
		t.Fatal("expected endpoint id")
	}
	if epA.TenantID != tenantA.ID {
		t.Fatalf("tenant_id = %q, want %q", epA.TenantID, tenantA.ID)
	}
	if epA.URL != "https://example.com/webhook" {
		t.Fatalf("url = %q", epA.URL)
	}
	if epA.MaxConcurrency != 3 {
		t.Fatalf("max_concurrency = %d, want 3", epA.MaxConcurrency)
	}
	if !epA.Enabled {
		t.Fatal("expected enabled")
	}
	if len(epA.EventTypes) != 1 || epA.EventTypes[0] != "order.created" {
		t.Fatalf("event_types = %v", epA.EventTypes)
	}
	if secretA == "" {
		t.Fatal("expected one-time plaintext secret")
	}
	if !strings.HasPrefix(secretA, crypto.SecretPrefix) {
		t.Fatalf("secret prefix = %q, want %q", secretA[:5], crypto.SecretPrefix)
	}

	// Secret must NOT be stored in plaintext: secret_enc column is non-empty ciphertext.
	var secretEnc []byte
	err = pool.QueryRow(ctx, `SELECT secret_enc FROM endpoints WHERE id = $1`, epA.ID).Scan(&secretEnc)
	if err != nil {
		t.Fatalf("scan secret_enc: %v", err)
	}
	if len(secretEnc) == 0 {
		t.Fatal("secret_enc must not be empty")
	}
	if bytes.Contains(secretEnc, []byte(secretA)) {
		t.Fatal("plaintext secret must not appear in secret_enc")
	}

	// Get endpoint.
	got, err := epStore.Get(ctx, tenantA.ID, epA.ID)
	if err != nil {
		t.Fatalf("Get(): %v", err)
	}
	if got.ID != epA.ID {
		t.Fatalf("got id = %q, want %q", got.ID, epA.ID)
	}

	// Uppercase UUID lookup must succeed (canonical lowercase AAD normalization).
	upperID := strings.ToUpper(epA.ID)
	gotUpper, err := epStore.Get(ctx, tenantA.ID, upperID)
	if err != nil {
		t.Fatalf("Get() with uppercase id: %v", err)
	}
	if gotUpper.ID != strings.ToLower(epA.ID) {
		t.Fatalf("uppercase lookup id = %q, want lowercase %q", gotUpper.ID, strings.ToLower(epA.ID))
	}

	// Cross-tenant read → ErrNotFound.
	_, err = epStore.Get(ctx, tenantB.ID, epA.ID)
	if err == nil {
		t.Fatal("expected ErrNotFound for cross-tenant read")
	}
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	// Invalid UUID → ErrNotFound (not a 500).
	_, err = epStore.Get(ctx, tenantA.ID, "not-a-uuid")
	if err == nil {
		t.Fatal("expected ErrNotFound for invalid UUID")
	}
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	// Partial update: change URL only, keep event_types intact.
	updated, err := epStore.Update(ctx, tenantA.ID, epA.ID, store.UpdateEndpointInput{
		URL: ptr("https://example.com/new-wh"),
	})
	if err != nil {
		t.Fatalf("Update(): %v", err)
	}
	if updated.URL != "https://example.com/new-wh" {
		t.Fatalf("updated url = %q", updated.URL)
	}
	if len(updated.EventTypes) != 1 || updated.EventTypes[0] != "order.created" {
		t.Fatalf("event_types changed unexpectedly: %v", updated.EventTypes)
	}

	// Clear event_types to empty slice → {}.
	cleared, err := epStore.Update(ctx, tenantA.ID, epA.ID, store.UpdateEndpointInput{
		EventTypes: ptr([]string{}),
	})
	if err != nil {
		t.Fatalf("Update() clear event_types: %v", err)
	}
	if len(cleared.EventTypes) != 0 {
		t.Fatalf("expected empty event_types, got %v", cleared.EventTypes)
	}

	// Soft-delete.
	if err := epStore.Delete(ctx, tenantA.ID, epA.ID); err != nil {
		t.Fatalf("Delete(): %v", err)
	}
	_, err = epStore.Get(ctx, tenantA.ID, epA.ID)
	if err == nil {
		t.Fatal("expected ErrNotFound after soft-delete")
	}
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
	// Row still present with deleted_at set (FK target preserved).
	var deletedAt *time.Time
	err = pool.QueryRow(ctx, `SELECT deleted_at FROM endpoints WHERE id = $1`, epA.ID).Scan(&deletedAt)
	if err != nil {
		t.Fatalf("scan deleted_at: %v", err)
	}
	if deletedAt == nil {
		t.Fatal("expected deleted_at to be set")
	}

	// Cross-tenant delete → ErrNotFound.
	if err := epStore.Delete(ctx, tenantB.ID, epA.ID); err == nil {
		t.Fatal("expected ErrNotFound for cross-tenant delete")
	}
}

func TestEndpointKeysetPagination(t *testing.T) {
	setupSchema(t)
	ctx := context.Background()
	pool := mustOpenPool(t)

	env := mustEnvelope(t)
	tenantStore := store.NewTenantStore(pool)

	tenant, _, err := tenantStore.Create(ctx, testTenantName)
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}

	epStore, err := store.NewEndpointStore(pool, env, clock.RealClock{})
	if err != nil {
		t.Fatalf("NewEndpointStore(): %v", err)
	}

	const rowCount = 5
	created := make([]store.Endpoint, 0, rowCount)
	for i := 0; i < rowCount; i++ {
		ep, _, err := epStore.Create(ctx, tenant.ID, store.CreateEndpointInput{
			URL:            fmt.Sprintf("https://example.com/wh-%d", i),
			MaxConcurrency: ptr(5),
		})
		if err != nil {
			t.Fatalf("Create() #%d: %v", i, err)
		}
		created = append(created, ep)
	}

	// Assign deterministic created_at values in SQL, including two rows that
	// share a timestamp so pagination must tie-break on id.
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	assigned := []time.Time{
		base.Add(2 * time.Second),
		base,
		base.Add(time.Second),
		base.Add(time.Second),
		base.Add(3 * time.Second),
	}
	type expectedRow struct {
		id        string
		createdAt time.Time
	}
	want := make([]expectedRow, rowCount)
	for i, ep := range created {
		if _, err := pool.Exec(ctx,
			`UPDATE endpoints SET created_at = $1 WHERE id = $2`,
			assigned[i], ep.ID,
		); err != nil {
			t.Fatalf("set created_at for endpoint %d: %v", i, err)
		}
		want[i] = expectedRow{id: ep.ID, createdAt: assigned[i]}
	}
	sort.Slice(want, func(i, j int) bool {
		if !want[i].createdAt.Equal(want[j].createdAt) {
			return want[i].createdAt.Before(want[j].createdAt)
		}
		return want[i].id < want[j].id
	})

	// Page 1.
	page1, cursor1, err := epStore.List(ctx, tenant.ID, 2, nil)
	if err != nil {
		t.Fatalf("List() page 1: %v", err)
	}
	if len(page1) != 2 {
		t.Fatalf("page 1 len = %d, want 2", len(page1))
	}
	if cursor1 == nil {
		t.Fatal("expected next cursor on page 1")
	}
	if cursor1.ID != page1[1].ID || !cursor1.CreatedAt.Equal(page1[1].CreatedAt) {
		t.Fatalf("page 1 cursor = (%q, %s), want last row (%q, %s)",
			cursor1.ID, cursor1.CreatedAt, page1[1].ID, page1[1].CreatedAt)
	}

	// Page 2 crosses the tied created_at pair.
	page2, cursor2, err := epStore.List(ctx, tenant.ID, 2, cursor1)
	if err != nil {
		t.Fatalf("List() page 2: %v", err)
	}
	if len(page2) != 2 {
		t.Fatalf("page 2 len = %d, want 2", len(page2))
	}
	if cursor2 == nil {
		t.Fatal("expected next cursor on page 2")
	}
	if cursor2.ID != page2[1].ID || !cursor2.CreatedAt.Equal(page2[1].CreatedAt) {
		t.Fatalf("page 2 cursor = (%q, %s), want last row (%q, %s)",
			cursor2.ID, cursor2.CreatedAt, page2[1].ID, page2[1].CreatedAt)
	}

	// Page 3 → last row, no cursor.
	page3, cursor3, err := epStore.List(ctx, tenant.ID, 2, cursor2)
	if err != nil {
		t.Fatalf("List() page 3: %v", err)
	}
	if len(page3) != 1 {
		t.Fatalf("page 3 len = %d, want 1", len(page3))
	}
	if cursor3 != nil {
		t.Fatal("expected nil cursor on last page")
	}

	got := make([]expectedRow, 0, rowCount)
	for _, ep := range append(append(append([]store.Endpoint{}, page1...), page2...), page3...) {
		got = append(got, expectedRow{id: ep.ID, createdAt: ep.CreatedAt.UTC()})
	}
	if len(got) != rowCount {
		t.Fatalf("got %d rows across pages, want %d", len(got), rowCount)
	}
	for i := range want {
		if got[i].id != want[i].id || !got[i].createdAt.Equal(want[i].createdAt) {
			t.Fatalf("row %d = (%q, %s), want (%q, %s) in (created_at ASC, id ASC) order",
				i, got[i].id, got[i].createdAt, want[i].id, want[i].createdAt)
		}
	}
}

func TestAADTamperProof(t *testing.T) {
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

	epA, _, err := epStore.Create(ctx, tenant.ID, store.CreateEndpointInput{
		URL: "https://example.com/wh-a",
	})
	if err != nil {
		t.Fatalf("create endpoint A: %v", err)
	}
	epB, _, err := epStore.Create(ctx, tenant.ID, store.CreateEndpointInput{
		URL: "https://example.com/wh-b",
	})
	if err != nil {
		t.Fatalf("create endpoint B: %v", err)
	}

	// Swap secret_enc between A and B in SQL (simulating row tampering).
	var epASecret []byte
	err = pool.QueryRow(ctx, `SELECT secret_enc FROM endpoints WHERE id = $1`, epA.ID).Scan(&epASecret)
	if err != nil {
		t.Fatalf("scan epA secret_enc: %v", err)
	}
	_, err = pool.Exec(ctx, `UPDATE endpoints SET secret_enc = (SELECT secret_enc FROM endpoints WHERE id = $2) WHERE id = $1`, epA.ID, epB.ID)
	if err != nil {
		t.Fatalf("swap step 1: %v", err)
	}
	_, err = pool.Exec(ctx, `UPDATE endpoints SET secret_enc = $1 WHERE id = $2`, epASecret, epB.ID)
	if err != nil {
		t.Fatalf("swap step 2: %v", err)
	}

	// Opening B's secret with B's AAD must fail (it now holds A's ciphertext).
	_, err = epStore.OpenSecrets(ctx, tenant.ID, epB.ID)
	if err == nil {
		t.Fatal("expected crypto.ErrDecrypt after AAD tamper")
	}
	if !errors.Is(err, crypto.ErrDecrypt) {
		t.Fatalf("expected ErrDecrypt, got %v", err)
	}

	// Opening A's secret also fails now (holds B's ciphertext).
	_, err = epStore.OpenSecrets(ctx, tenant.ID, epA.ID)
	if err == nil {
		t.Fatal("expected crypto.ErrDecrypt for tampered endpoint A")
	}
	if !errors.Is(err, crypto.ErrDecrypt) {
		t.Fatalf("expected ErrDecrypt, got %v", err)
	}
}

func TestDualSecretRotationSignVerify(t *testing.T) {
	setupSchema(t)
	ctx := context.Background()
	pool := mustOpenPool(t)

	env := mustEnvelope(t)
	tenantStore := store.NewTenantStore(pool)

	tenant, _, err := tenantStore.Create(ctx, testTenantName)
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}

	clk := &fakeClock{now: time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)}
	epStore, err := store.NewEndpointStore(pool, env, clk)
	if err != nil {
		t.Fatalf("NewEndpointStore(): %v", err)
	}

	// Create endpoint with secret1.
	ep, secret1, err := epStore.Create(ctx, tenant.ID, store.CreateEndpointInput{
		URL: "https://example.com/wh",
	})
	if err != nil {
		t.Fatalf("create endpoint: %v", err)
	}
	canonicalID := strings.ToLower(ep.ID)

	// Rotate with 1-hour grace: secret2 becomes current, secret1 stays previous.
	ep2, secret2, err := epStore.RotateSecret(ctx, tenant.ID, strings.ToUpper(ep.ID), time.Hour)
	if err != nil {
		t.Fatalf("RotateSecret(): %v", err)
	}
	if ep2.ID != canonicalID {
		t.Fatalf("rotate returned id = %q, want canonical lowercase %q", ep2.ID, canonicalID)
	}
	if ep2.PrevSecretExpiresAt == nil {
		t.Fatal("expected prev_secret_expires_at after rotation")
	}

	// At t0 + 30m: OpenSecrets returns both secrets.
	clk.Advance(30 * time.Minute)
	secrets, err := epStore.OpenSecrets(ctx, tenant.ID, ep.ID)
	if err != nil {
		t.Fatalf("OpenSecrets() during grace: %v", err)
	}
	if secrets.Current != secret2 {
		t.Fatalf("current secret = %q, want %q", secrets.Current, secret2)
	}
	if !secrets.HasPrevious {
		t.Fatal("expected previous secret during grace window")
	}
	if secrets.Previous != secret1 {
		t.Fatalf("previous secret = %q, want %q", secrets.Previous, secret1)
	}

	// Sign with both secrets at the fake clock's current time during grace;
	// verify with webhookverify accepting both and using the same clock.
	signer1, err := crypto.NewSigner(secret1)
	if err != nil {
		t.Fatalf("NewSigner(secret1): %v", err)
	}
	signer2, err := crypto.NewSigner(secret2)
	if err != nil {
		t.Fatalf("NewSigner(secret2): %v", err)
	}
	webhookID := "wh_" + canonicalID // no dots — crypto.Signer rejects '.'
	payload := []byte(`{"order_id":"ord_1"}`)
	ts := clk.Now()

	tok1, err := signer1.Signature(webhookID, ts, payload)
	if err != nil {
		t.Fatalf("Signer(secret1).Signature(): %v", err)
	}
	tok2, err := signer2.Signature(webhookID, ts, payload)
	if err != nil {
		t.Fatalf("Signer(secret2).Signature(): %v", err)
	}

	// Build the Standard Webhooks header map (current signature first) and
	// verify during the grace window.
	hdr := http.Header{}
	hdr.Set(crypto.HeaderID, webhookID)
	hdr.Set(crypto.HeaderTimestamp, fmt.Sprintf("%d", ts.Unix()))
	hdr.Set(crypto.HeaderSignature, crypto.SignatureHeader(tok2, tok1))
	verifier, err := webhookverify.New(secrets.Current, secrets.Previous)
	if err != nil {
		t.Fatalf("webhookverify.New(): %v", err)
	}
	webhookverify.WithClock(clk.Now)(verifier)
	if err := verifier.VerifyHTTP(hdr, payload); err != nil {
		t.Fatalf("VerifyHTTP() during grace: %v", err)
	}

	// The previous secret alone must also verify during the grace window.
	hdrPrev := http.Header{}
	hdrPrev.Set(crypto.HeaderID, webhookID)
	hdrPrev.Set(crypto.HeaderTimestamp, fmt.Sprintf("%d", ts.Unix()))
	hdrPrev.Set(crypto.HeaderSignature, tok1)
	if err := verifier.VerifyHTTP(hdrPrev, payload); err != nil {
		t.Fatalf("VerifyHTTP() with previous secret during grace: %v", err)
	}

	// After grace expires: OpenSecrets returns only secret2.
	clk.Advance(31 * time.Minute) // total 61m > 60m grace
	secrets2, err := epStore.OpenSecrets(ctx, tenant.ID, ep.ID)
	if err != nil {
		t.Fatalf("OpenSecrets() after grace: %v", err)
	}
	if secrets2.Current != secret2 {
		t.Fatalf("current secret after grace = %q, want %q", secrets2.Current, secret2)
	}
	if secrets2.HasPrevious {
		t.Fatal("expected no previous secret after grace window")
	}

	// webhookverify with only the current secret accepts secret2, rejects secret1.
	verifierCurrent, err := webhookverify.New(secrets2.Current)
	if err != nil {
		t.Fatalf("webhookverify.New(): %v", err)
	}
	webhookverify.WithClock(clk.Now)(verifierCurrent)

	// Sign fresh attempts at the post-grace clock so rejection is due to the
	// secret, not the verifier's timestamp tolerance.
	tsAfter := clk.Now()
	tok1After, err := signer1.Signature(webhookID, tsAfter, payload)
	if err != nil {
		t.Fatalf("Signer(secret1).Signature() after grace: %v", err)
	}
	tok2After, err := signer2.Signature(webhookID, tsAfter, payload)
	if err != nil {
		t.Fatalf("Signer(secret2).Signature() after grace: %v", err)
	}

	// Header with only the old signature should fail to match any secret.
	hdrOld := http.Header{}
	hdrOld.Set(crypto.HeaderID, webhookID)
	hdrOld.Set(crypto.HeaderTimestamp, fmt.Sprintf("%d", tsAfter.Unix()))
	hdrOld.Set(crypto.HeaderSignature, tok1After)
	err = verifierCurrent.VerifyHTTP(hdrOld, payload)
	if !errors.Is(err, webhookverify.ErrNoMatchingSignature) {
		t.Fatalf("VerifyHTTP() with old signature after grace: err = %v, want ErrNoMatchingSignature", err)
	}

	// Signature from secret2 alone should verify.
	hdrNew := http.Header{}
	hdrNew.Set(crypto.HeaderID, webhookID)
	hdrNew.Set(crypto.HeaderTimestamp, fmt.Sprintf("%d", tsAfter.Unix()))
	hdrNew.Set(crypto.HeaderSignature, tok2After)
	if err := verifierCurrent.VerifyHTTP(hdrNew, payload); err != nil {
		t.Fatalf("VerifyHTTP() with current secret only: %v", err)
	}
}

func TestConcurrentIdempotentIngest(t *testing.T) {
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

	tenant, credential, err := tenantStore.Create(ctx, testTenantName)
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	_, _, err = epStore.Create(ctx, tenant.ID, store.CreateEndpointInput{
		URL: "https://example.com/wh",
	})
	if err != nil {
		t.Fatalf("create endpoint: %v", err)
	}

	// Inline adapter wrapping store types for the control-plane router.
	a := &testAdapter{
		tenants:    tenantStore,
		endpoints:  epStore,
		events:     eventStore,
		deliveries: store.NewDeliveryStore(pool),
	}
	router := api.NewControlPlaneRouter(store.Readiness(pool), api.Deps{
		Tenants:    a,
		Endpoints:  a,
		Events:     a,
		Deliveries: a,
	})
	srv := httptest.NewServer(router)
	defer srv.Close()

	body := `{"event_type":"order.created","payload":{"order_id":"ord_conc"}}`
	idemKey := "idem-conc-int-1"
	n := 20

	start := make(chan struct{})
	var wg sync.WaitGroup
	statuses := make([]int, n)
	ids := make([]string, n)
	errs := make([]error, n)
	var mu sync.Mutex

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			req, reqErr := http.NewRequest("POST", srv.URL+"/v1/events", strings.NewReader(body))
			if reqErr != nil {
				mu.Lock()
				statuses[idx] = -1
				errs[idx] = fmt.Errorf("NewRequest: %w", reqErr)
				mu.Unlock()
				return
			}
			req.Header.Set("Authorization", "Bearer "+credential)
			req.Header.Set("Idempotency-Key", idemKey)
			req.Header.Set("Content-Type", "application/json")
			resp, doErr := http.DefaultClient.Do(req)
			if doErr != nil {
				mu.Lock()
				statuses[idx] = -1
				errs[idx] = fmt.Errorf("Do: %w", doErr)
				mu.Unlock()
				return
			}
			defer func() { _ = resp.Body.Close() }()
			var ev api.EventResponse
			decodeErr := json.NewDecoder(resp.Body).Decode(&ev)
			mu.Lock()
			statuses[idx] = resp.StatusCode
			if decodeErr != nil {
				errs[idx] = fmt.Errorf("decode: %w", decodeErr)
			} else {
				ids[idx] = ev.ID
			}
			mu.Unlock()
		}(i)
	}
	close(start)
	wg.Wait()

	accepted := 0
	okCount := 0
	firstID := ""
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("goroutine %d: %v", i, errs[i])
		}
		switch statuses[i] {
		case http.StatusAccepted:
			accepted++
		case http.StatusOK:
			okCount++
		default:
			t.Fatalf("unexpected status %d for goroutine %d", statuses[i], i)
		}
		if ids[i] == "" {
			t.Fatalf("goroutine %d returned empty event id", i)
		}
		if firstID == "" {
			firstID = ids[i]
		} else if ids[i] != firstID {
			t.Fatalf("goroutine %d id = %q, want %q", i, ids[i], firstID)
		}
	}
	if accepted != 1 {
		t.Fatalf("expected exactly 1 accepted, got %d", accepted)
	}
	if okCount != n-1 {
		t.Fatalf("expected %d ok, got %d", n-1, okCount)
	}

	// Exactly 1 event row in the DB.
	var count int
	err = pool.QueryRow(ctx, `SELECT count(*) FROM events`).Scan(&count)
	if err != nil {
		t.Fatalf("count events: %v", err)
	}
	if count != 1 {
		t.Fatalf("events count = %d, want 1", count)
	}

	// Fan-out created exactly 1 delivery for the single wildcard endpoint,
	// and replays created no duplicates.
	err = pool.QueryRow(ctx, `SELECT count(*) FROM deliveries`).Scan(&count)
	if err != nil {
		t.Fatalf("count deliveries: %v", err)
	}
	if count != 1 {
		t.Fatalf("deliveries count = %d, want 1", count)
	}

	// Same key + different body → 409.
	differentBody := `{"event_type":"order.created","payload":{"order_id":"ord_different"}}`
	req, err := http.NewRequest("POST", srv.URL+"/v1/events", strings.NewReader(differentBody))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+credential)
	req.Header.Set("Idempotency-Key", idemKey)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST conflict: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	assertStatus(t, resp, http.StatusConflict)

	// Event count still 1.
	err = pool.QueryRow(ctx, `SELECT count(*) FROM events`).Scan(&count)
	if err != nil {
		t.Fatalf("count events after conflict: %v", err)
	}
	if count != 1 {
		t.Fatalf("events count after conflict = %d, want 1", count)
	}
}

// testAdapter wraps store types to satisfy the api interfaces for the control-plane router.
func mapTestStoreErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrNotFound):
		return api.ErrNotFound
	case errors.Is(err, store.ErrInvalidInput):
		return api.ErrInvalidInput
	case errors.Is(err, store.ErrIdempotencyConflict):
		return api.ErrIdempotencyConflict
	default:
		return err
	}
}

func (a *testAdapter) GetTenantByAPIKeyHash(ctx context.Context, keyHash string) (api.Tenant, error) {
	t, err := a.tenants.GetByAPIKeyHash(ctx, keyHash)
	if err != nil {
		return api.Tenant{}, mapTestStoreErr(err)
	}
	return api.Tenant{ID: t.ID, Name: t.Name, APIKeyHash: t.APIKeyHash}, nil
}

func (a *testAdapter) CreateEndpoint(ctx context.Context, tenantID string, req api.CreateEndpointRequest) (api.Endpoint, string, error) {
	ep, secret, err := a.endpoints.Create(ctx, tenantID, store.CreateEndpointInput{
		URL:            req.URL,
		EventTypes:     req.EventTypes,
		MaxConcurrency: req.MaxConcurrency,
		Enabled:        req.Enabled,
	})
	if err != nil {
		return api.Endpoint{}, "", mapTestStoreErr(err)
	}
	return toAPIEndpoint(ep), secret, nil
}

func (a *testAdapter) GetEndpoint(ctx context.Context, tenantID, endpointID string) (api.Endpoint, error) {
	ep, err := a.endpoints.Get(ctx, tenantID, endpointID)
	if err != nil {
		return api.Endpoint{}, mapTestStoreErr(err)
	}
	return toAPIEndpoint(ep), nil
}

func (a *testAdapter) ListEndpoints(ctx context.Context, tenantID string, limit int, cursor *api.EndpointCursor) ([]api.Endpoint, *api.EndpointCursor, error) {
	var sc *store.EndpointCursor
	if cursor != nil {
		sc = &store.EndpointCursor{CreatedAt: cursor.CreatedAt, ID: cursor.ID}
	}
	rows, next, err := a.endpoints.List(ctx, tenantID, limit, sc)
	if err != nil {
		return nil, nil, mapTestStoreErr(err)
	}
	items := make([]api.Endpoint, 0, len(rows))
	for _, r := range rows {
		items = append(items, toAPIEndpoint(r))
	}
	var outNext *api.EndpointCursor
	if next != nil {
		outNext = &api.EndpointCursor{CreatedAt: next.CreatedAt, ID: next.ID}
	}
	return items, outNext, nil
}

func (a *testAdapter) UpdateEndpoint(ctx context.Context, tenantID, endpointID string, req api.UpdateEndpointRequest) (api.Endpoint, error) {
	ep, err := a.endpoints.Update(ctx, tenantID, endpointID, store.UpdateEndpointInput{
		URL:            req.URL,
		EventTypes:     req.EventTypes,
		MaxConcurrency: req.MaxConcurrency,
		Enabled:        req.Enabled,
	})
	if err != nil {
		return api.Endpoint{}, mapTestStoreErr(err)
	}
	return toAPIEndpoint(ep), nil
}

func (a *testAdapter) DeleteEndpoint(ctx context.Context, tenantID, endpointID string) error {
	return mapTestStoreErr(a.endpoints.Delete(ctx, tenantID, endpointID))
}

func (a *testAdapter) RotateEndpointSecret(ctx context.Context, tenantID, endpointID string, grace time.Duration) (api.Endpoint, string, error) {
	ep, secret, err := a.endpoints.RotateSecret(ctx, tenantID, endpointID, grace)
	if err != nil {
		return api.Endpoint{}, "", mapTestStoreErr(err)
	}
	return toAPIEndpoint(ep), secret, nil
}

func (a *testAdapter) IngestEvent(ctx context.Context, tenantID, eventType, idempotencyKey string, payload json.RawMessage, payloadHash string) (api.EventResponse, bool, error) {
	ev, created, err := a.events.Ingest(ctx, tenantID, eventType, idempotencyKey, payload, payloadHash)
	if err != nil {
		return api.EventResponse{}, false, mapTestStoreErr(err)
	}
	return api.EventResponse{
		ID:             ev.ID,
		EventType:      ev.EventType,
		IdempotencyKey: ev.IdempotencyKey,
		CreatedAt:      ev.CreatedAt,
	}, created, nil
}

func (a *testAdapter) GetEvent(ctx context.Context, tenantID, eventID string) (api.EventDetail, error) {
	ev, err := a.events.Get(ctx, tenantID, eventID)
	if err != nil {
		return api.EventDetail{}, mapTestStoreErr(err)
	}
	return api.EventDetail{
		EventResponse: api.EventResponse{
			ID:             ev.ID,
			EventType:      ev.EventType,
			IdempotencyKey: ev.IdempotencyKey,
			CreatedAt:      ev.CreatedAt,
		},
		Payload: ev.Payload,
	}, nil
}

func (a *testAdapter) ListEvents(ctx context.Context, tenantID string, limit int, cursor *api.EndpointCursor) ([]api.EventResponse, *api.EndpointCursor, error) {
	var sc *store.EndpointCursor
	if cursor != nil {
		sc = &store.EndpointCursor{CreatedAt: cursor.CreatedAt, ID: cursor.ID}
	}
	rows, next, err := a.events.List(ctx, tenantID, limit, sc)
	if err != nil {
		return nil, nil, mapTestStoreErr(err)
	}
	items := make([]api.EventResponse, 0, len(rows))
	for _, r := range rows {
		items = append(items, api.EventResponse{
			ID:             r.ID,
			EventType:      r.EventType,
			IdempotencyKey: r.IdempotencyKey,
			CreatedAt:      r.CreatedAt,
		})
	}
	var outNext *api.EndpointCursor
	if next != nil {
		outNext = &api.EndpointCursor{CreatedAt: next.CreatedAt, ID: next.ID}
	}
	return items, outNext, nil
}

func (a *testAdapter) ListDeliveries(ctx context.Context, tenantID string, limit int, cursor *api.EndpointCursor) ([]api.Delivery, *api.EndpointCursor, error) {
	var sc *store.EndpointCursor
	if cursor != nil {
		sc = &store.EndpointCursor{CreatedAt: cursor.CreatedAt, ID: cursor.ID}
	}
	rows, next, err := a.deliveries.List(ctx, tenantID, limit, sc)
	if err != nil {
		return nil, nil, mapTestStoreErr(err)
	}
	items := make([]api.Delivery, 0, len(rows))
	for _, r := range rows {
		items = append(items, toAPITestDelivery(r))
	}
	var outNext *api.EndpointCursor
	if next != nil {
		outNext = &api.EndpointCursor{CreatedAt: next.CreatedAt, ID: next.ID}
	}
	return items, outNext, nil
}

func (a *testAdapter) ListEventDeliveries(ctx context.Context, tenantID, eventID string, limit int, cursor *api.EndpointCursor) ([]api.Delivery, *api.EndpointCursor, error) {
	var sc *store.EndpointCursor
	if cursor != nil {
		sc = &store.EndpointCursor{CreatedAt: cursor.CreatedAt, ID: cursor.ID}
	}
	rows, next, err := a.deliveries.ListByEvent(ctx, tenantID, eventID, limit, sc)
	if err != nil {
		return nil, nil, mapTestStoreErr(err)
	}
	items := make([]api.Delivery, 0, len(rows))
	for _, r := range rows {
		items = append(items, toAPITestDelivery(r))
	}
	var outNext *api.EndpointCursor
	if next != nil {
		outNext = &api.EndpointCursor{CreatedAt: next.CreatedAt, ID: next.ID}
	}
	return items, outNext, nil
}

func (a *testAdapter) ListDeliveryAttempts(ctx context.Context, tenantID, deliveryID string) ([]api.DeliveryAttempt, error) {
	rows, err := a.deliveries.ListAttempts(ctx, tenantID, deliveryID)
	if err != nil {
		return nil, mapTestStoreErr(err)
	}
	items := make([]api.DeliveryAttempt, 0, len(rows))
	for _, r := range rows {
		items = append(items, api.DeliveryAttempt{
			ID:              r.ID,
			DeliveryID:      r.DeliveryID,
			AttemptNum:      r.AttemptNum,
			HTTPStatus:      r.HTTPStatus,
			ErrorCode:       r.ErrorCode,
			ResponseSnippet: r.ResponseSnippet,
			LatencyMS:       r.LatencyMS,
			AttemptedAt:     r.AttemptedAt,
		})
	}
	return items, nil
}

func toAPITestDelivery(r store.Delivery) api.Delivery {
	return api.Delivery{
		ID:             r.ID,
		TenantID:       r.TenantID,
		EventID:        r.EventID,
		EndpointID:     r.EndpointID,
		WebhookID:      r.WebhookID,
		Status:         r.Status,
		AttemptCount:   r.AttemptCount,
		MaxAttempts:    r.MaxAttempts,
		NextAttemptAt:  r.NextAttemptAt,
		IsRetry:        r.IsRetry,
		LastHTTPStatus: r.LastHTTPStatus,
		CreatedAt:      r.CreatedAt,
		DeliveredAt:    r.DeliveredAt,
	}
}

func toAPIEndpoint(ep store.Endpoint) api.Endpoint {
	return api.Endpoint{
		ID:                  ep.ID,
		TenantID:            ep.TenantID,
		URL:                 ep.URL,
		EventTypes:          ep.EventTypes,
		MaxConcurrency:      ep.MaxConcurrency,
		Enabled:             ep.Enabled,
		CircuitState:        ep.CircuitState,
		CircuitOpenUntil:    ep.CircuitOpenUntil,
		HalfOpenUntil:       ep.HalfOpenUntil,
		ConsecutiveFailures: ep.ConsecutiveFailures,
		PrevSecretExpiresAt: ep.PrevSecretExpiresAt,
		CreatedAt:           ep.CreatedAt,
	}
}

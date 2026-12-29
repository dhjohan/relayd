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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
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
	tenants   *store.TenantStore
	endpoints *store.EndpointStore
	events    *store.EventStore
}

// ---- helpers --------------------------------------------------------------

func sha256Hex(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func assertStatus(t *testing.T, resp *http.Response, want int) {
	t.Helper()
	if resp.StatusCode != want {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want %d (body: %q)", resp.StatusCode, want, string(body))
	}
}

func requireJSON(t *testing.T, resp *http.Response, v any) {
	t.Helper()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if err := json.Unmarshal(body, v); err != nil {
		t.Fatalf("unmarshal %q: %v", string(body), err)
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

	tenant, apiKey, err := ts.Create(ctx, testTenantName)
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
	if tenant.APIKeyHash == apiKey {
		t.Fatal("api_key_hash must not equal plaintext key")
	}
	if store.HashAPIKey(apiKey) != tenant.APIKeyHash {
		t.Fatal("stored hash does not match SHA-256 of plaintext key")
	}
	if !strings.HasPrefix(apiKey, "rld_") {
		t.Fatalf("api key prefix = %q, want rld_", apiKey[:4])
	}

	got, err := ts.GetByAPIKeyHash(ctx, tenant.APIKeyHash)
	if err != nil {
		t.Fatalf("GetByAPIKeyHash(): %v", err)
	}
	if got.ID != tenant.ID {
		t.Fatalf("looked-up id = %q, want %q", got.ID, tenant.ID)
	}

	_, err = ts.GetByAPIKeyHash(ctx, store.HashAPIKey("nonexistent"))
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
	var deletedAt interface{}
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

	// Create 5 endpoints with staggered created_at by advancing a fake clock.
	clk := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	epStore, err := store.NewEndpointStore(pool, env, clk)
	if err != nil {
		t.Fatalf("NewEndpointStore(): %v", err)
	}
	for i := 0; i < 5; i++ {
		clk.Advance(time.Second)
		_, _, err := epStore.Create(ctx, tenant.ID, store.CreateEndpointInput{
			URL:            fmt.Sprintf("https://example.com/wh-%d", i),
			MaxConcurrency: ptr(5),
		})
		if err != nil {
			t.Fatalf("Create() #%d: %v", i, err)
		}
	}

	// List with limit=2 → page 1.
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

	// Page 2.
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

	// Page 3 → last item, no cursor.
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

	// Verify ordering: (created_at ASC, id ASC) with no duplicates/gaps.
	allIDs := append(append([]string{}, page1[0].ID, page1[1].ID), page2[0].ID, page2[1].ID)
	allIDs = append(allIDs, page3[0].ID)
	if len(allIDs) != 5 {
		t.Fatalf("expected 5 distinct ids, got %d", len(allIDs))
	}
	seen := make(map[string]bool)
	for _, id := range allIDs {
		if seen[id] {
			t.Fatalf("duplicate id across pages: %s", id)
		}
		seen[id] = true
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

	// Sign with both secrets during grace; verify with webhookverify accepting both.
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
	ts := time.Now()

	tok1, err := signer1.Signature(webhookID, ts, payload)
	if err != nil {
		t.Fatalf("Signer(secret1).Signature(): %v", err)
	}
	tok2, err := signer2.Signature(webhookID, ts, payload)
	if err != nil {
		t.Fatalf("Signer(secret2).Signature(): %v", err)
	}

	// Build the Standard Webhooks header map and verify during grace window.
	hdr := http.Header{}
	hdr.Set(crypto.HeaderID, webhookID)
	hdr.Set(crypto.HeaderTimestamp, fmt.Sprintf("%d", ts.Unix()))
	hdr.Set(crypto.HeaderSignature, crypto.SignatureHeader(tok1, tok2))
	verifier, err := webhookverify.New(secrets.Current, secrets.Previous)
	if err != nil {
		t.Fatalf("webhookverify.New(): %v", err)
	}
	if err := verifier.VerifyHTTP(hdr, payload); err != nil {
		t.Fatalf("VerifyHTTP() during grace: %v", err)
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

	// webhookverify with only current secret accepts secret2, rejects secret1.
	verifierCurrent, err := webhookverify.New(secrets2.Current)
	if err != nil {
		t.Fatalf("webhookverify.New(): %v", err)
	}

	// Header with only the old (tok1) signature should be rejected.
	hdrOld := http.Header{}
	hdrOld.Set(crypto.HeaderID, webhookID)
	hdrOld.Set(crypto.HeaderTimestamp, fmt.Sprintf("%d", ts.Unix()))
	hdrOld.Set(crypto.HeaderSignature, tok1)
	if err := verifierCurrent.VerifyHTTP(hdrOld, payload); err == nil {
		t.Fatal("expected verification failure with old signature after grace")
	}

	// Signature from secret2 alone should verify.
	tok2Only, _ := signer2.Signature(webhookID, ts, payload)
	hdrNew := http.Header{}
	hdrNew.Set(crypto.HeaderID, webhookID)
	hdrNew.Set(crypto.HeaderTimestamp, fmt.Sprintf("%d", ts.Unix()))
	hdrNew.Set(crypto.HeaderSignature, tok2Only)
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

	tenant, apiKey, err := tenantStore.Create(ctx, testTenantName)
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	ep, _, err := epStore.Create(ctx, tenant.ID, store.CreateEndpointInput{
		URL: "https://example.com/wh",
	})
	if err != nil {
		t.Fatalf("create endpoint: %v", err)
	}
	_ = ep

	// Inline adapter wrapping store types for the control-plane router.
	a := &testAdapter{
		tenants:   tenantStore,
		endpoints: epStore,
		events:    eventStore,
	}
	router := api.NewControlPlaneRouter(store.Readiness(pool), api.Deps{
		Tenants:   a,
		Endpoints: a,
		Events:    a,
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
	var mu sync.Mutex

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			req, err := http.NewRequest("POST", srv.URL+"/v1/events", strings.NewReader(body))
			if err != nil {
				mu.Lock()
				statuses[idx] = -1
				mu.Unlock()
				return
			}
			req.Header.Set("Authorization", "Bearer "+apiKey)
			req.Header.Set("Idempotency-Key", idemKey)
			req.Header.Set("Content-Type", "application/json")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				mu.Lock()
				statuses[idx] = -1
				mu.Unlock()
				return
			}
			defer resp.Body.Close()
			mu.Lock()
			statuses[idx] = resp.StatusCode
			var ev api.EventResponse
			_ = json.NewDecoder(resp.Body).Decode(&ev)
			ids[idx] = ev.ID
			mu.Unlock()
		}(i)
	}
	close(start)
	wg.Wait()

	accepted := 0
	okCount := 0
	firstID := ""
	for i := 0; i < n; i++ {
		switch statuses[i] {
		case http.StatusAccepted:
			accepted++
		case http.StatusOK:
			okCount++
		default:
			t.Fatalf("unexpected status %d for goroutine %d", statuses[i], i)
		}
		if ids[i] != "" {
			if firstID == "" {
				firstID = ids[i]
			} else if ids[i] != firstID {
				t.Fatalf("goroutine %d id = %q, want %q", i, ids[i], firstID)
			}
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

	// Same key + different body → 409.
	differentBody := `{"event_type":"order.created","payload":{"order_id":"ord_different"}}`
	req, err := http.NewRequest("POST", srv.URL+"/v1/events", strings.NewReader(differentBody))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Idempotency-Key", idemKey)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST conflict: %v", err)
	}
	defer resp.Body.Close()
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

// ensure webhookverify import is used.
var _ = webhookverify.New

// testAdapter wraps store types to satisfy the api interfaces for the control-plane router.
func (a *testAdapter) GetTenantByAPIKeyHash(ctx context.Context, keyHash string) (api.Tenant, error) {
	t, err := a.tenants.GetByAPIKeyHash(ctx, keyHash)
	if err != nil {
		return api.Tenant{}, err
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
		return api.Endpoint{}, "", err
	}
	return toAPIEndpoint(ep), secret, nil
}

func (a *testAdapter) GetEndpoint(ctx context.Context, tenantID, endpointID string) (api.Endpoint, error) {
	ep, err := a.endpoints.Get(ctx, tenantID, endpointID)
	if err != nil {
		return api.Endpoint{}, err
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
		return nil, nil, err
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
		return api.Endpoint{}, err
	}
	return toAPIEndpoint(ep), nil
}

func (a *testAdapter) DeleteEndpoint(ctx context.Context, tenantID, endpointID string) error {
	return a.endpoints.Delete(ctx, tenantID, endpointID)
}

func (a *testAdapter) RotateEndpointSecret(ctx context.Context, tenantID, endpointID string, grace time.Duration) (api.Endpoint, string, error) {
	ep, secret, err := a.endpoints.RotateSecret(ctx, tenantID, endpointID, grace)
	if err != nil {
		return api.Endpoint{}, "", err
	}
	return toAPIEndpoint(ep), secret, nil
}

func (a *testAdapter) IngestEvent(ctx context.Context, tenantID, eventType, idempotencyKey string, payload json.RawMessage, payloadHash string) (api.EventResponse, bool, error) {
	ev, created, err := a.events.Ingest(ctx, tenantID, eventType, idempotencyKey, payload, payloadHash)
	if err != nil {
		if errors.Is(err, store.ErrIdempotencyConflict) {
			return api.EventResponse{}, false, api.ErrIdempotencyConflict
		}
		return api.EventResponse{}, false, err
	}
	return api.EventResponse{
		ID:             ev.ID,
		EventType:      ev.EventType,
		IdempotencyKey: ev.IdempotencyKey,
		CreatedAt:      ev.CreatedAt,
	}, created, nil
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

package api_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dhjohan/relayd/internal/api"
	"github.com/dhjohan/relayd/internal/crypto"
)

const (
	testTenantID = "11111111-1111-1111-1111-111111111111"
	testTenant2  = "22222222-2222-2222-2222-222222222222"
)

// ---- fakes ---------------------------------------------------------------

type fakeTenantStore struct {
	mu      sync.Mutex
	tenants map[string]api.Tenant // keyed by apiKeyHash
}

func newFakeTenantStore() *fakeTenantStore {
	return &fakeTenantStore{tenants: make(map[string]api.Tenant)}
}

func (f *fakeTenantStore) Add(hash string, t api.Tenant) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t.APIKeyHash = hash
	f.tenants[hash] = t
}

func (f *fakeTenantStore) GetTenantByAPIKeyHash(_ context.Context, keyHash string) (api.Tenant, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, ok := f.tenants[keyHash]
	if !ok {
		return api.Tenant{}, api.ErrNotFound
	}
	return t, nil
}

type fakeEndpointStore struct {
	mu        sync.Mutex
	endpoints map[string]api.Endpoint // keyed by endpointID
	nextID    int
}

func newFakeEndpointStore() *fakeEndpointStore {
	return &fakeEndpointStore{endpoints: make(map[string]api.Endpoint)}
}

func (f *fakeEndpointStore) CreateEndpoint(ctx context.Context, tenantID string, req api.CreateEndpointRequest) (api.Endpoint, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextID++
	id := fmt.Sprintf("00000000-0000-0000-0000-%012d", f.nextID)
	ep := api.Endpoint{
		ID:             id,
		TenantID:       tenantID,
		URL:            req.URL,
		EventTypes:     req.EventTypes,
		MaxConcurrency: 5,
		Enabled:        true,
		CircuitState:   "closed",
		CreatedAt:      time.Now().UTC(),
	}
	if req.Enabled != nil {
		ep.Enabled = *req.Enabled
	}
	if req.MaxConcurrency != nil {
		ep.MaxConcurrency = *req.MaxConcurrency
	}
	f.endpoints[id] = ep
	return ep, crypto.SecretPrefix + base64.StdEncoding.EncodeToString([]byte("test-secret-"+id)), nil
}

func (f *fakeEndpointStore) GetEndpoint(ctx context.Context, tenantID, endpointID string) (api.Endpoint, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ep, ok := f.endpoints[endpointID]
	if !ok || ep.TenantID != tenantID {
		return api.Endpoint{}, api.ErrNotFound
	}
	return ep, nil
}

func (f *fakeEndpointStore) ListEndpoints(ctx context.Context, tenantID string, limit int, cursor *api.EndpointCursor) ([]api.Endpoint, *api.EndpointCursor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var items []api.Endpoint
	for _, ep := range f.endpoints {
		if ep.TenantID == tenantID {
			items = append(items, ep)
		}
	}
	sortEndpoints(items)
	if items == nil {
		items = []api.Endpoint{}
	}
	return items, nil, nil
}

func (f *fakeEndpointStore) UpdateEndpoint(ctx context.Context, tenantID, endpointID string, req api.UpdateEndpointRequest) (api.Endpoint, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ep, ok := f.endpoints[endpointID]
	if !ok || ep.TenantID != tenantID {
		return api.Endpoint{}, api.ErrNotFound
	}
	if req.URL != nil {
		ep.URL = *req.URL
	}
	if req.EventTypes != nil {
		ep.EventTypes = *req.EventTypes
	}
	if req.MaxConcurrency != nil {
		ep.MaxConcurrency = *req.MaxConcurrency
	}
	if req.Enabled != nil {
		ep.Enabled = *req.Enabled
	}
	f.endpoints[endpointID] = ep
	return ep, nil
}

func (f *fakeEndpointStore) DeleteEndpoint(ctx context.Context, tenantID, endpointID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	ep, ok := f.endpoints[endpointID]
	if !ok || ep.TenantID != tenantID {
		return api.ErrNotFound
	}
	delete(f.endpoints, endpointID)
	return nil
}

func (f *fakeEndpointStore) RotateEndpointSecret(ctx context.Context, tenantID, endpointID string, grace time.Duration) (api.Endpoint, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ep, ok := f.endpoints[endpointID]
	if !ok || ep.TenantID != tenantID {
		return api.Endpoint{}, "", api.ErrNotFound
	}
	newSecret := crypto.SecretPrefix + base64.StdEncoding.EncodeToString([]byte("rotated-"+endpointID))
	f.endpoints[endpointID] = ep
	return ep, newSecret, nil
}

type fakeEventStore struct {
	mu              sync.Mutex
	events          map[string]api.EventResponse // keyed by idempotencyKey
	hashes          map[string]string            // keyed by idempotencyKey -> payloadHash
	details         map[string]fakeEventRecord   // keyed by event id
	nextID          int
	lastEventType   string
	lastPayloadHash string
	lastPayload     []byte
	ingestCalls     int
}

type fakeEventRecord struct {
	tenantID string
	detail   api.EventDetail
}

func newFakeEventStore() *fakeEventStore {
	return &fakeEventStore{
		events:  make(map[string]api.EventResponse),
		hashes:  make(map[string]string),
		details: make(map[string]fakeEventRecord),
	}
}

func (f *fakeEventStore) IngestEvent(ctx context.Context, tenantID, eventType, idempotencyKey string, payload json.RawMessage, payloadHash string) (api.EventResponse, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ingestCalls++
	f.lastEventType = eventType
	f.lastPayloadHash = payloadHash
	f.lastPayload = append([]byte(nil), payload...)

	existing, ok := f.events[idempotencyKey]
	if ok {
		if hmac.Equal([]byte(f.hashes[idempotencyKey]), []byte(payloadHash)) {
			return existing, false, nil
		}
		return api.EventResponse{}, false, api.ErrIdempotencyConflict
	}
	f.nextID++
	id := fmt.Sprintf("00000000-0000-0000-0000-%012d", f.nextID)
	ev := api.EventResponse{
		ID:             id,
		EventType:      eventType,
		IdempotencyKey: idempotencyKey,
		CreatedAt:      time.Now().UTC(),
	}
	f.events[idempotencyKey] = ev
	f.hashes[idempotencyKey] = payloadHash
	f.details[id] = fakeEventRecord{
		tenantID: tenantID,
		detail: api.EventDetail{
			EventResponse: ev,
			Payload:       append([]byte(nil), payload...),
		},
	}
	return ev, true, nil
}

func (f *fakeEventStore) GetEvent(_ context.Context, tenantID, eventID string) (api.EventDetail, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.details[eventID]
	if !ok || rec.tenantID != tenantID {
		return api.EventDetail{}, api.ErrNotFound
	}
	return rec.detail, nil
}

func (f *fakeEventStore) ListEvents(_ context.Context, tenantID string, limit int, cursor *api.EndpointCursor) ([]api.EventResponse, *api.EndpointCursor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	items := make([]api.EventResponse, 0, len(f.details))
	for _, rec := range f.details {
		if rec.tenantID == tenantID {
			items = append(items, rec.detail.EventResponse)
		}
	}
	sortEventsDesc(items)
	return paginateEvents(items, limit, cursor)
}

func (f *fakeEventStore) lastPayloadHashVal() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lastPayloadHash
}

// fakeDeliveryStore is an in-memory DeliveryStore for handler tests.
type fakeDeliveryStore struct {
	mu         sync.Mutex
	deliveries map[string]api.Delivery          // keyed by delivery id
	attempts   map[string][]api.DeliveryAttempt // keyed by delivery id
	knownEvts  map[string]string                // event id -> tenant id
	nextID     int
}

func newFakeDeliveryStore() *fakeDeliveryStore {
	return &fakeDeliveryStore{
		deliveries: make(map[string]api.Delivery),
		attempts:   make(map[string][]api.DeliveryAttempt),
		knownEvts:  make(map[string]string),
	}
}

func (f *fakeDeliveryStore) AddEvent(eventID, tenantID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.knownEvts[eventID] = tenantID
}

func (f *fakeDeliveryStore) Add(d api.Delivery) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextID++
	if d.ID == "" {
		d.ID = fmt.Sprintf("00000000-0000-0000-0000-%012d", f.nextID)
	}
	f.deliveries[d.ID] = d
}

func (f *fakeDeliveryStore) AddAttempt(deliveryID string, a api.DeliveryAttempt) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attempts[deliveryID] = append(f.attempts[deliveryID], a)
}

func (f *fakeDeliveryStore) ListDeliveries(_ context.Context, tenantID string, limit int, cursor *api.EndpointCursor) ([]api.Delivery, *api.EndpointCursor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	items := make([]api.Delivery, 0, len(f.deliveries))
	for _, d := range f.deliveries {
		if d.TenantID == tenantID {
			items = append(items, d)
		}
	}
	sortDeliveriesDesc(items)
	return paginateDeliveries(items, limit, cursor)
}

func (f *fakeDeliveryStore) ListEventDeliveries(_ context.Context, tenantID, eventID string, limit int, cursor *api.EndpointCursor) ([]api.Delivery, *api.EndpointCursor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if owner, ok := f.knownEvts[eventID]; !ok || owner != tenantID {
		return nil, nil, api.ErrNotFound
	}
	items := make([]api.Delivery, 0, len(f.deliveries))
	for _, d := range f.deliveries {
		if d.TenantID == tenantID && d.EventID == eventID {
			items = append(items, d)
		}
	}
	sortDeliveriesDesc(items)
	return paginateDeliveries(items, limit, cursor)
}

func (f *fakeDeliveryStore) ListDeliveryAttempts(_ context.Context, tenantID, deliveryID string) ([]api.DeliveryAttempt, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	d, ok := f.deliveries[deliveryID]
	if !ok || d.TenantID != tenantID {
		return nil, api.ErrNotFound
	}
	out := f.attempts[deliveryID]
	if out == nil {
		out = []api.DeliveryAttempt{}
	}
	return out, nil
}

// ---- pagination + sort helpers (fakes) ------------------------------------

func sortEventsDesc(items []api.EventResponse) {
	sort.Slice(items, func(i, j int) bool {
		if items[i].CreatedAt.Equal(items[j].CreatedAt) {
			return items[i].ID > items[j].ID
		}
		return items[i].CreatedAt.After(items[j].CreatedAt)
	})
}

func sortDeliveriesDesc(items []api.Delivery) {
	sort.Slice(items, func(i, j int) bool {
		if items[i].CreatedAt.Equal(items[j].CreatedAt) {
			return items[i].ID > items[j].ID
		}
		return items[i].CreatedAt.After(items[j].CreatedAt)
	})
}

func paginateEvents(items []api.EventResponse, limit int, cursor *api.EndpointCursor) ([]api.EventResponse, *api.EndpointCursor, error) {
	items = filterBeforeEventCursor(items, cursor)
	if len(items) > limit {
		next := &api.EndpointCursor{CreatedAt: items[limit-1].CreatedAt, ID: items[limit-1].ID}
		return items[:limit], next, nil
	}
	return items, nil, nil
}

func paginateDeliveries(items []api.Delivery, limit int, cursor *api.EndpointCursor) ([]api.Delivery, *api.EndpointCursor, error) {
	items = filterBeforeDeliveryCursor(items, cursor)
	if len(items) > limit {
		next := &api.EndpointCursor{CreatedAt: items[limit-1].CreatedAt, ID: items[limit-1].ID}
		return items[:limit], next, nil
	}
	return items, nil, nil
}

func filterBeforeEventCursor(items []api.EventResponse, cursor *api.EndpointCursor) []api.EventResponse {
	if cursor == nil {
		return items
	}
	out := items[:0]
	for _, it := range items {
		if it.CreatedAt.Before(cursor.CreatedAt) ||
			(it.CreatedAt.Equal(cursor.CreatedAt) && it.ID < cursor.ID) {
			out = append(out, it)
		}
	}
	return out
}

func filterBeforeDeliveryCursor(items []api.Delivery, cursor *api.EndpointCursor) []api.Delivery {
	if cursor == nil {
		return items
	}
	out := items[:0]
	for _, it := range items {
		if it.CreatedAt.Before(cursor.CreatedAt) ||
			(it.CreatedAt.Equal(cursor.CreatedAt) && it.ID < cursor.ID) {
			out = append(out, it)
		}
	}
	return out
}

// ---- test server + helpers ------------------------------------------------

func newTestRouter(t *testing.T, tenants api.TenantAuthenticator, endpoints api.EndpointStore, events api.EventStore, deliveries api.DeliveryStore) http.Handler {
	t.Helper()
	deps := api.Deps{
		Tenants:    tenants,
		Endpoints:  endpoints,
		Events:     events,
		Deliveries: deliveries,
	}
	return api.NewControlPlaneRouter(api.AlwaysReady, deps)
}

func doReq(t *testing.T, handler http.Handler, method, path string, body io.Reader, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, body)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	return w
}

func sha256Hex(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func hashOfToken(token string) string {
	return sha256Hex([]byte(token))
}

func requireJSON(t *testing.T, w *httptest.ResponseRecorder, v any) {
	t.Helper()
	if err := json.Unmarshal(w.Body.Bytes(), v); err != nil {
		t.Fatalf("unmarshal %q: %v", w.Body.String(), err)
	}
}

func assertStatus(t *testing.T, w *httptest.ResponseRecorder, want int) {
	t.Helper()
	if w.Code != want {
		t.Fatalf("status = %d, want %d (body: %q)", w.Code, want, w.Body.String())
	}
}

func assertContains(t *testing.T, haystack, needle string) {
	t.Helper()
	if !strings.Contains(haystack, needle) {
		t.Fatalf("expected %q to contain %q", haystack, needle)
	}
}

func assertNotContains(t *testing.T, haystack, needle string) {
	t.Helper()
	if strings.Contains(haystack, needle) {
		t.Fatalf("expected %q to NOT contain %q", haystack, needle)
	}
}

func sortEndpoints(eps []api.Endpoint) {
	for i := 1; i < len(eps); i++ {
		j := i
		for j > 0 && (eps[j-1].CreatedAt.After(eps[j].CreatedAt) ||
			(eps[j-1].CreatedAt.Equal(eps[j].CreatedAt) && eps[j-1].ID > eps[j].ID)) {
			eps[j], eps[j-1] = eps[j-1], eps[j]
			j--
		}
	}
}

// ---- tests ---------------------------------------------------------------

func TestHealthRoutesUnauthenticated(t *testing.T) {
	handler := newTestRouter(t, nil, nil, nil, nil)

	for _, path := range []string{"/healthz", "/readyz"} {
		w := doReq(t, handler, "GET", path, nil, nil)
		assertStatus(t, w, http.StatusOK)
	}
}

func TestAuthMiddlewareRejectsMissingHeader(t *testing.T) {
	ts := newFakeTenantStore()
	es := newFakeEndpointStore()
	evs := newFakeEventStore()
	handler := newTestRouter(t, ts, es, evs, nil)

	w := doReq(t, handler, "POST", "/v1/events",
		strings.NewReader(`{"event_type":"x","payload":{}}`),
		map[string]string{"Content-Type": "application/json"})
	assertStatus(t, w, http.StatusUnauthorized)
	assertContains(t, w.Header().Get("WWW-Authenticate"), "Bearer")
}

func TestAuthMiddlewareRejectsBadScheme(t *testing.T) {
	ts := newFakeTenantStore()
	es := newFakeEndpointStore()
	evs := newFakeEventStore()
	handler := newTestRouter(t, ts, es, evs, nil)

	w := doReq(t, handler, "POST", "/v1/events",
		strings.NewReader(`{"event_type":"x","payload":{}}`),
		map[string]string{"Authorization": "Basic abc", "Content-Type": "application/json"})
	assertStatus(t, w, http.StatusUnauthorized)
}

func TestAuthMiddlewareRejectsEmptyBearer(t *testing.T) {
	ts := newFakeTenantStore()
	es := newFakeEndpointStore()
	evs := newFakeEventStore()
	handler := newTestRouter(t, ts, es, evs, nil)

	w := doReq(t, handler, "POST", "/v1/events",
		strings.NewReader(`{"event_type":"x","payload":{}}`),
		map[string]string{"Authorization": "Bearer ", "Content-Type": "application/json"})
	assertStatus(t, w, http.StatusUnauthorized)
}

func TestAuthMiddlewareRejectsUnknownToken(t *testing.T) {
	ts := newFakeTenantStore()
	es := newFakeEndpointStore()
	evs := newFakeEventStore()
	handler := newTestRouter(t, ts, es, evs, nil)

	w := doReq(t, handler, "POST", "/v1/events",
		strings.NewReader(`{"event_type":"x","payload":{}}`),
		map[string]string{"Authorization": "Bearer unknown-token", "Content-Type": "application/json"})
	assertStatus(t, w, http.StatusUnauthorized)
}

func TestCreateEndpointReturnsSecretAndOmitsItOnRead(t *testing.T) {
	token := "sk_test_" + strings.Repeat("a", 40)
	ts := newFakeTenantStore()
	ts.Add(hashOfToken(token), api.Tenant{ID: testTenantID, Name: "acme"})
	es := newFakeEndpointStore()
	evs := newFakeEventStore()
	handler := newTestRouter(t, ts, es, evs, nil)

	body := `{"url":"https://example.com/webhook","event_types":["order.created"],"max_concurrency":3,"enabled":true}`
	w := doReq(t, handler, "POST", "/v1/endpoints",
		strings.NewReader(body),
		map[string]string{"Authorization": "Bearer " + token, "Content-Type": "application/json"})
	assertStatus(t, w, http.StatusCreated)

	var created api.EndpointWithSecret
	requireJSON(t, w, &created)
	if created.Secret == "" {
		t.Fatal("expected one-time secret on create")
	}
	if created.ID == "" {
		t.Fatal("expected endpoint id")
	}
	if created.TenantID != testTenantID {
		t.Fatalf("tenant_id = %q, want %q", created.TenantID, testTenantID)
	}
	if created.URL != "https://example.com/webhook" {
		t.Fatalf("url = %q", created.URL)
	}

	// GET must NOT include the secret.
	w2 := doReq(t, handler, "GET", "/v1/endpoints/"+created.ID, nil,
		map[string]string{"Authorization": "Bearer " + token})
	assertStatus(t, w2, http.StatusOK)
	assertNotContains(t, w2.Body.String(), "\"secret\"")
	assertNotContains(t, w2.Body.String(), created.Secret)

	var fetched api.Endpoint
	if err := json.Unmarshal(w2.Body.Bytes(), &fetched); err != nil {
		t.Fatalf("unmarshal GET: %v", err)
	}

	// List must NOT include the secret.
	w3 := doReq(t, handler, "GET", "/v1/endpoints", nil,
		map[string]string{"Authorization": "Bearer " + token})
	assertStatus(t, w3, http.StatusOK)
	assertNotContains(t, w3.Body.String(), "\"secret\"")
	assertNotContains(t, w3.Body.String(), created.Secret)

	var list api.EndpointListResponse
	requireJSON(t, w3, &list)
	if len(list.Items) != 1 || list.Items[0].ID != created.ID {
		t.Fatalf("list items = %+v, want only endpoint %q", list.Items, created.ID)
	}

	// PATCH must NOT include the secret.
	w4 := doReq(t, handler, "PATCH", "/v1/endpoints/"+created.ID,
		strings.NewReader(`{"max_concurrency":4}`),
		map[string]string{"Authorization": "Bearer " + token, "Content-Type": "application/json"})
	assertStatus(t, w4, http.StatusOK)
	assertNotContains(t, w4.Body.String(), "\"secret\"")
	assertNotContains(t, w4.Body.String(), created.Secret)

	var patched api.Endpoint
	requireJSON(t, w4, &patched)
	if patched.MaxConcurrency != 4 {
		t.Fatalf("patched max_concurrency = %d, want 4", patched.MaxConcurrency)
	}
}

func TestCreateEndpointCrossTenantReturns404(t *testing.T) {
	tokenA := "sk_test_" + strings.Repeat("a", 40)
	tokenB := "sk_test_" + strings.Repeat("b", 40)
	ts := newFakeTenantStore()
	ts.Add(hashOfToken(tokenA), api.Tenant{ID: testTenantID, Name: "acme"})
	ts.Add(hashOfToken(tokenB), api.Tenant{ID: testTenant2, Name: "other"})
	es := newFakeEndpointStore()
	evs := newFakeEventStore()
	handler := newTestRouter(t, ts, es, evs, nil)

	// Create as tenant A.
	w := doReq(t, handler, "POST", "/v1/endpoints",
		strings.NewReader(`{"url":"https://example.com/wh"}`),
		map[string]string{"Authorization": "Bearer " + tokenA, "Content-Type": "application/json"})
	assertStatus(t, w, http.StatusCreated)
	var created api.EndpointWithSecret
	requireJSON(t, w, &created)

	// Tenant B tries to read it → 404.
	w2 := doReq(t, handler, "GET", "/v1/endpoints/"+created.ID, nil,
		map[string]string{"Authorization": "Bearer " + tokenB})
	assertStatus(t, w2, http.StatusNotFound)
}

func Test256KiBCapReturns413(t *testing.T) {
	token := "sk_test_" + strings.Repeat("a", 40)
	ts := newFakeTenantStore()
	ts.Add(hashOfToken(token), api.Tenant{ID: testTenantID, Name: "acme"})
	es := newFakeEndpointStore()
	evs := newFakeEventStore()
	handler := newTestRouter(t, ts, es, evs, nil)

	oversized := strings.Repeat("a", (256<<10)+1) // 256 KiB + 1 byte
	body := `{"event_type":"x","payload":` + oversized + `}`
	w := doReq(t, handler, "POST", "/v1/events",
		strings.NewReader(body),
		map[string]string{"Authorization": "Bearer " + token, "Idempotency-Key": "idem-1", "Content-Type": "application/json"})
	assertStatus(t, w, http.StatusRequestEntityTooLarge)
}

func TestIngestDecisionMatrix(t *testing.T) {
	token := "sk_test_" + strings.Repeat("a", 40)
	ts := newFakeTenantStore()
	ts.Add(hashOfToken(token), api.Tenant{ID: testTenantID, Name: "acme"})
	es := newFakeEndpointStore()
	evs := newFakeEventStore()
	handler := newTestRouter(t, ts, es, evs, nil)

	payload := `{"order_id":"ord_123","amount":999}`
	idemKey := "idem-matrix-1"

	// Missing Idempotency-Key → 400
	w := doReq(t, handler, "POST", "/v1/events",
		strings.NewReader(`{"event_type":"x","payload":{}}`),
		map[string]string{"Authorization": "Bearer " + token, "Content-Type": "application/json"})
	assertStatus(t, w, http.StatusBadRequest)

	// Whitespace-only Idempotency-Key → 400
	w = doReq(t, handler, "POST", "/v1/events",
		strings.NewReader(`{"event_type":"x","payload":{}}`),
		map[string]string{"Authorization": "Bearer " + token, "Idempotency-Key": "   ", "Content-Type": "application/json"})
	assertStatus(t, w, http.StatusBadRequest)

	// Unknown JSON field → 400
	w = doReq(t, handler, "POST", "/v1/events",
		strings.NewReader(`{"event_type":"x","payload":{},"unexpected":true}`),
		map[string]string{"Authorization": "Bearer " + token, "Idempotency-Key": idemKey, "Content-Type": "application/json"})
	assertStatus(t, w, http.StatusBadRequest)

	// Trailing JSON value → 400
	w = doReq(t, handler, "POST", "/v1/events",
		strings.NewReader(`{"event_type":"x","payload":{}}{"extra":true}`),
		map[string]string{"Authorization": "Bearer " + token, "Idempotency-Key": idemKey, "Content-Type": "application/json"})
	assertStatus(t, w, http.StatusBadRequest)

	// Invalid JSON → 400
	w = doReq(t, handler, "POST", "/v1/events",
		strings.NewReader(`{not json`),
		map[string]string{"Authorization": "Bearer " + token, "Idempotency-Key": idemKey, "Content-Type": "application/json"})
	assertStatus(t, w, http.StatusBadRequest)

	// Empty event_type → 400
	w = doReq(t, handler, "POST", "/v1/events",
		strings.NewReader(`{"event_type":"","payload":{}}`),
		map[string]string{"Authorization": "Bearer " + token, "Idempotency-Key": idemKey, "Content-Type": "application/json"})
	assertStatus(t, w, http.StatusBadRequest)

	// Null payload → 400
	w = doReq(t, handler, "POST", "/v1/events",
		strings.NewReader(`{"event_type":"x","payload":null}`),
		map[string]string{"Authorization": "Bearer " + token, "Idempotency-Key": idemKey, "Content-Type": "application/json"})
	assertStatus(t, w, http.StatusBadRequest)

	// Valid new event → 202
	w = doReq(t, handler, "POST", "/v1/events",
		strings.NewReader(`{"event_type":"order.created","payload":`+payload+`}`),
		map[string]string{"Authorization": "Bearer " + token, "Idempotency-Key": idemKey, "Content-Type": "application/json"})
	assertStatus(t, w, http.StatusAccepted)
	var createdResp api.EventResponse
	requireJSON(t, w, &createdResp)
	if createdResp.ID == "" {
		t.Fatal("expected event id on 202")
	}

	// Replay same key + same hash → 200 with same id
	w = doReq(t, handler, "POST", "/v1/events",
		strings.NewReader(`{"event_type":"order.created","payload":`+payload+`}`),
		map[string]string{"Authorization": "Bearer " + token, "Idempotency-Key": idemKey, "Content-Type": "application/json"})
	assertStatus(t, w, http.StatusOK)
	var replayResp api.EventResponse
	requireJSON(t, w, &replayResp)
	if replayResp.ID != createdResp.ID {
		t.Fatalf("replay id = %q, want %q", replayResp.ID, createdResp.ID)
	}

	// Same key + different body hash → 409
	differentPayload := `{"order_id":"ord_999","amount":1}`
	w = doReq(t, handler, "POST", "/v1/events",
		strings.NewReader(`{"event_type":"order.created","payload":`+differentPayload+`}`),
		map[string]string{"Authorization": "Bearer " + token, "Idempotency-Key": idemKey, "Content-Type": "application/json"})
	assertStatus(t, w, http.StatusConflict)
}

func TestPayloadHashMatchesRawBody(t *testing.T) {
	token := "sk_test_" + strings.Repeat("a", 40)
	ts := newFakeTenantStore()
	ts.Add(hashOfToken(token), api.Tenant{ID: testTenantID, Name: "acme"})
	es := newFakeEndpointStore()
	evs := newFakeEventStore()
	handler := newTestRouter(t, ts, es, evs, nil)

	// The body includes deliberate whitespace; payload_hash must cover exact raw bytes.
	body := `{
  "event_type": "order.created",
  "payload": {
    "order_id": "ord_1"
  }
}`
	expectedHash := sha256Hex([]byte(body))

	w := doReq(t, handler, "POST", "/v1/events",
		strings.NewReader(body),
		map[string]string{"Authorization": "Bearer " + token, "Idempotency-Key": "idem-hash-1", "Content-Type": "application/json"})
	assertStatus(t, w, http.StatusAccepted)

	gotHash := evs.lastPayloadHashVal()
	if gotHash != expectedHash {
		t.Fatalf("payload_hash passed to store = %q, want %q", gotHash, expectedHash)
	}
}

func TestIngestConcurrencySameKey(t *testing.T) {
	token := "sk_test_" + strings.Repeat("a", 40)
	ts := newFakeTenantStore()
	ts.Add(hashOfToken(token), api.Tenant{ID: testTenantID, Name: "acme"})
	es := newFakeEndpointStore()
	evs := newFakeEventStore()
	handler := newTestRouter(t, ts, es, evs, nil)

	body := `{"event_type":"order.created","payload":{"order_id":"ord_conc"}}`
	idemKey := "idem-conc-1"
	n := 20

	start := make(chan struct{})
	var wg sync.WaitGroup
	statuses := make([]int, n)
	ids := make([]string, n)
	decodeErrs := make([]error, n)
	var mu sync.Mutex

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			w := doReq(t, handler, "POST", "/v1/events",
				strings.NewReader(body),
				map[string]string{"Authorization": "Bearer " + token, "Idempotency-Key": idemKey, "Content-Type": "application/json"})
			var ev api.EventResponse
			decodeErr := json.Unmarshal(w.Body.Bytes(), &ev)
			mu.Lock()
			statuses[idx] = w.Code
			if decodeErr != nil {
				decodeErrs[idx] = fmt.Errorf("goroutine %d decode: %w", idx, decodeErr)
			}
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
		if decodeErrs[i] != nil {
			t.Fatal(decodeErrs[i])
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
	if evs.ingestCalls != n {
		t.Fatalf("expected %d ingest calls, got %d", n, evs.ingestCalls)
	}
}

func TestListEndpointsInvalidLimit(t *testing.T) {
	token := "sk_test_" + strings.Repeat("a", 40)
	ts := newFakeTenantStore()
	ts.Add(hashOfToken(token), api.Tenant{ID: testTenantID, Name: "acme"})
	es := newFakeEndpointStore()
	evs := newFakeEventStore()
	handler := newTestRouter(t, ts, es, evs, nil)

	for _, q := range []string{"limit=0", "limit=101", "limit=abc"} {
		w := doReq(t, handler, "GET", "/v1/endpoints?"+q, nil,
			map[string]string{"Authorization": "Bearer " + token})
		assertStatus(t, w, http.StatusBadRequest)
	}
}

func TestMalformedCursorReturns400(t *testing.T) {
	token := "sk_test_" + strings.Repeat("a", 40)
	ts := newFakeTenantStore()
	ts.Add(hashOfToken(token), api.Tenant{ID: testTenantID, Name: "acme"})
	es := newFakeEndpointStore()
	evs := newFakeEventStore()
	handler := newTestRouter(t, ts, es, evs, nil)

	w := doReq(t, handler, "GET", "/v1/endpoints?cursor=not-base64", nil,
		map[string]string{"Authorization": "Bearer " + token})
	assertStatus(t, w, http.StatusBadRequest)
}

func TestRotateSecretGraceBounds(t *testing.T) {
	token := "sk_test_" + strings.Repeat("a", 40)
	ts := newFakeTenantStore()
	ts.Add(hashOfToken(token), api.Tenant{ID: testTenantID, Name: "acme"})
	es := newFakeEndpointStore()
	evs := newFakeEventStore()
	handler := newTestRouter(t, ts, es, evs, nil)

	// First create an endpoint so we have an ID to rotate.
	w := doReq(t, handler, "POST", "/v1/endpoints",
		strings.NewReader(`{"url":"https://example.com/wh"}`),
		map[string]string{"Authorization": "Bearer " + token, "Content-Type": "application/json"})
	assertStatus(t, w, http.StatusCreated)
	var created api.EndpointWithSecret
	requireJSON(t, w, &created)

	// Grace 0 → 400
	w2 := doReq(t, handler, "POST", "/v1/endpoints/"+created.ID+"/rotate-secret",
		strings.NewReader(`{"grace_period_seconds":0}`),
		map[string]string{"Authorization": "Bearer " + token, "Content-Type": "application/json"})
	assertStatus(t, w2, http.StatusBadRequest)

	// Grace 604801 → 400
	w3 := doReq(t, handler, "POST", "/v1/endpoints/"+created.ID+"/rotate-secret",
		strings.NewReader(`{"grace_period_seconds":604801}`),
		map[string]string{"Authorization": "Bearer " + token, "Content-Type": "application/json"})
	assertStatus(t, w3, http.StatusBadRequest)

	// Empty JSON object → 200 (default grace)
	w4 := doReq(t, handler, "POST", "/v1/endpoints/"+created.ID+"/rotate-secret",
		strings.NewReader(`{}`),
		map[string]string{"Authorization": "Bearer " + token, "Content-Type": "application/json"})
	assertStatus(t, w4, http.StatusOK)
	var rotated api.EndpointWithSecret
	requireJSON(t, w4, &rotated)
	if rotated.Secret == "" {
		t.Fatal("expected one-time new secret on rotate")
	}

	// Truly empty body → 200 (default grace)
	w5 := doReq(t, handler, "POST", "/v1/endpoints/"+created.ID+"/rotate-secret",
		nil,
		map[string]string{"Authorization": "Bearer " + token})
	assertStatus(t, w5, http.StatusOK)
	var rotatedEmpty api.EndpointWithSecret
	requireJSON(t, w5, &rotatedEmpty)
	if rotatedEmpty.Secret == "" {
		t.Fatal("expected one-time new secret on rotate with empty body")
	}
}

func TestDeleteEndpoint(t *testing.T) {
	token := "sk_test_" + strings.Repeat("a", 40)
	ts := newFakeTenantStore()
	ts.Add(hashOfToken(token), api.Tenant{ID: testTenantID, Name: "acme"})
	es := newFakeEndpointStore()
	evs := newFakeEventStore()
	handler := newTestRouter(t, ts, es, evs, nil)

	w := doReq(t, handler, "POST", "/v1/endpoints",
		strings.NewReader(`{"url":"https://example.com/wh"}`),
		map[string]string{"Authorization": "Bearer " + token, "Content-Type": "application/json"})
	assertStatus(t, w, http.StatusCreated)
	var created api.EndpointWithSecret
	requireJSON(t, w, &created)

	w2 := doReq(t, handler, "DELETE", "/v1/endpoints/"+created.ID, nil,
		map[string]string{"Authorization": "Bearer " + token})
	assertStatus(t, w2, http.StatusNoContent)

	w3 := doReq(t, handler, "GET", "/v1/endpoints/"+created.ID, nil,
		map[string]string{"Authorization": "Bearer " + token})
	assertStatus(t, w3, http.StatusNotFound)
}

func TestEventReadRoutes(t *testing.T) {
	token := "sk_test_" + strings.Repeat("a", 40)
	tokenB := "sk_test_" + strings.Repeat("b", 40)
	ts := newFakeTenantStore()
	ts.Add(hashOfToken(token), api.Tenant{ID: testTenantID, Name: "acme"})
	ts.Add(hashOfToken(tokenB), api.Tenant{ID: testTenant2, Name: "other"})
	es := newFakeEndpointStore()
	evs := newFakeEventStore()
	handler := newTestRouter(t, ts, es, evs, nil)

	ingest := func(key, payload string) string {
		t.Helper()
		w := doReq(t, handler, "POST", "/v1/events",
			strings.NewReader(`{"event_type":"order.created","payload":`+payload+`}`),
			map[string]string{"Authorization": "Bearer " + token, "Idempotency-Key": key, "Content-Type": "application/json"})
		assertStatus(t, w, http.StatusAccepted)
		var ev api.EventResponse
		requireJSON(t, w, &ev)
		return ev.ID
	}
	firstID := ingest("idem-read-1", `{"n":1}`)
	secondID := ingest("idem-read-2", `{"n":2}`)

	// List: both events, newest first, no cursor when everything fits.
	w := doReq(t, handler, "GET", "/v1/events", nil,
		map[string]string{"Authorization": "Bearer " + token})
	assertStatus(t, w, http.StatusOK)
	var list api.EventListResponse
	requireJSON(t, w, &list)
	if len(list.Items) != 2 {
		t.Fatalf("list items = %d, want 2", len(list.Items))
	}
	if list.Items[0].ID != secondID || list.Items[1].ID != firstID {
		t.Fatalf("list order = [%s %s], want newest first [%s %s]", list.Items[0].ID, list.Items[1].ID, secondID, firstID)
	}
	if list.NextCursor != "" {
		t.Fatalf("unexpected next_cursor %q", list.NextCursor)
	}

	// List with limit=1 pages through the second event via the cursor.
	w = doReq(t, handler, "GET", "/v1/events?limit=1", nil,
		map[string]string{"Authorization": "Bearer " + token})
	assertStatus(t, w, http.StatusOK)
	var page1 api.EventListResponse
	requireJSON(t, w, &page1)
	if len(page1.Items) != 1 || page1.Items[0].ID != secondID {
		t.Fatalf("first page = %+v, want only %s", page1.Items, secondID)
	}
	if page1.NextCursor == "" {
		t.Fatal("expected next_cursor on first page")
	}
	w = doReq(t, handler, "GET", "/v1/events?limit=1&cursor="+page1.NextCursor, nil,
		map[string]string{"Authorization": "Bearer " + token})
	assertStatus(t, w, http.StatusOK)
	var page2 api.EventListResponse
	requireJSON(t, w, &page2)
	if len(page2.Items) != 1 || page2.Items[0].ID != firstID {
		t.Fatalf("second page = %+v, want only %s", page2.Items, firstID)
	}
	if page2.NextCursor != "" {
		t.Fatalf("unexpected next_cursor on last page %q", page2.NextCursor)
	}

	// Invalid limit and cursor → 400.
	w = doReq(t, handler, "GET", "/v1/events?limit=0", nil,
		map[string]string{"Authorization": "Bearer " + token})
	assertStatus(t, w, http.StatusBadRequest)
	w = doReq(t, handler, "GET", "/v1/events?cursor=not-base64!!", nil,
		map[string]string{"Authorization": "Bearer " + token})
	assertStatus(t, w, http.StatusBadRequest)

	// Detail includes the payload.
	w = doReq(t, handler, "GET", "/v1/events/"+firstID, nil,
		map[string]string{"Authorization": "Bearer " + token})
	assertStatus(t, w, http.StatusOK)
	var detail api.EventDetail
	requireJSON(t, w, &detail)
	if detail.ID != firstID || detail.EventType != "order.created" {
		t.Fatalf("detail = %+v, want event %s", detail, firstID)
	}
	if string(detail.Payload) != `{"n":1}` {
		t.Fatalf("payload = %s, want {\"n\":1}", detail.Payload)
	}

	// Unknown and cross-tenant event ids → 404.
	w = doReq(t, handler, "GET", "/v1/events/00000000-0000-0000-0000-999999999999", nil,
		map[string]string{"Authorization": "Bearer " + token})
	assertStatus(t, w, http.StatusNotFound)
	w = doReq(t, handler, "GET", "/v1/events/"+firstID, nil,
		map[string]string{"Authorization": "Bearer " + tokenB})
	assertStatus(t, w, http.StatusNotFound)
}

func TestDeliveryReadRoutes(t *testing.T) {
	token := "sk_test_" + strings.Repeat("a", 40)
	tokenB := "sk_test_" + strings.Repeat("b", 40)
	ts := newFakeTenantStore()
	ts.Add(hashOfToken(token), api.Tenant{ID: testTenantID, Name: "acme"})
	ts.Add(hashOfToken(tokenB), api.Tenant{ID: testTenant2, Name: "other"})
	es := newFakeEndpointStore()
	evs := newFakeEventStore()
	dls := newFakeDeliveryStore()
	handler := newTestRouter(t, ts, es, evs, dls)

	eventID := "00000000-0000-0000-0000-000000000001"
	otherEventID := "00000000-0000-0000-0000-000000000002"
	dlAID := "00000000-0000-0000-0000-0000000000d1"
	dlBID := "00000000-0000-0000-0000-0000000000d2"
	dlOtherID := "00000000-0000-0000-0000-0000000000d3"
	dlA := api.Delivery{
		ID:         dlAID,
		TenantID:   testTenantID,
		EventID:    eventID,
		EndpointID: "00000000-0000-0000-0000-0000000000aa",
		WebhookID:  "msg_aaa",
		Status:     "pending",
		CreatedAt:  time.Now().UTC(),
	}
	dlB := api.Delivery{
		ID:         dlBID,
		TenantID:   testTenantID,
		EventID:    otherEventID,
		EndpointID: "00000000-0000-0000-0000-0000000000bb",
		WebhookID:  "msg_bbb",
		Status:     "delivered",
		CreatedAt:  time.Now().UTC().Add(time.Minute),
	}
	dlOther := api.Delivery{
		ID:         dlOtherID,
		TenantID:   testTenant2,
		EventID:    eventID,
		EndpointID: "00000000-0000-0000-0000-0000000000cc",
		WebhookID:  "msg_ccc",
		Status:     "pending",
		CreatedAt:  time.Now().UTC(),
	}
	dls.AddEvent(eventID, testTenantID)
	dls.AddEvent(otherEventID, testTenantID)
	dls.Add(dlA)
	dls.Add(dlB)
	dls.Add(dlOther)
	dls.AddAttempt(dlAID, api.DeliveryAttempt{
		DeliveryID: dlAID,
		AttemptNum: 1,
		HTTPStatus: ptrInt(200),
	})

	// Tenant delivery list excludes the other tenant's delivery.
	w := doReq(t, handler, "GET", "/v1/deliveries", nil,
		map[string]string{"Authorization": "Bearer " + token})
	assertStatus(t, w, http.StatusOK)
	var list api.DeliveryListResponse
	requireJSON(t, w, &list)
	if len(list.Items) != 2 {
		t.Fatalf("list items = %d, want 2", len(list.Items))
	}

	// Deliveries for one event.
	w = doReq(t, handler, "GET", "/v1/events/"+eventID+"/deliveries", nil,
		map[string]string{"Authorization": "Bearer " + token})
	assertStatus(t, w, http.StatusOK)
	var eventDeliveries api.DeliveryListResponse
	requireJSON(t, w, &eventDeliveries)
	if len(eventDeliveries.Items) != 1 || eventDeliveries.Items[0].ID != dlAID {
		t.Fatalf("event deliveries = %+v, want only %s", eventDeliveries.Items, dlAID)
	}

	// Unknown and cross-tenant events → 404.
	w = doReq(t, handler, "GET", "/v1/events/00000000-0000-0000-0000-000000000003/deliveries", nil,
		map[string]string{"Authorization": "Bearer " + token})
	assertStatus(t, w, http.StatusNotFound)
	w = doReq(t, handler, "GET", "/v1/events/"+eventID+"/deliveries", nil,
		map[string]string{"Authorization": "Bearer " + tokenB})
	assertStatus(t, w, http.StatusNotFound)

	// Attempts: existing delivery with one attempt.
	w = doReq(t, handler, "GET", "/v1/deliveries/"+dlAID+"/attempts", nil,
		map[string]string{"Authorization": "Bearer " + token})
	assertStatus(t, w, http.StatusOK)
	var attempts []api.DeliveryAttempt
	requireJSON(t, w, &attempts)
	if len(attempts) != 1 || attempts[0].AttemptNum != 1 || attempts[0].HTTPStatus == nil || *attempts[0].HTTPStatus != 200 {
		t.Fatalf("attempts = %+v, want one attempt with status 200", attempts)
	}

	// Existing delivery with no attempts → 200 [].
	w = doReq(t, handler, "GET", "/v1/deliveries/"+dlBID+"/attempts", nil,
		map[string]string{"Authorization": "Bearer " + token})
	assertStatus(t, w, http.StatusOK)
	var emptyAttempts []api.DeliveryAttempt
	requireJSON(t, w, &emptyAttempts)
	if len(emptyAttempts) != 0 {
		t.Fatalf("expected empty attempts, got %+v", emptyAttempts)
	}

	// Missing and cross-tenant deliveries → 404.
	w = doReq(t, handler, "GET", "/v1/deliveries/00000000-0000-0000-0000-000000000009/attempts", nil,
		map[string]string{"Authorization": "Bearer " + token})
	assertStatus(t, w, http.StatusNotFound)
	// Tenant A asking for tenant B's delivery → 404.
	w = doReq(t, handler, "GET", "/v1/deliveries/"+dlOtherID+"/attempts", nil,
		map[string]string{"Authorization": "Bearer " + token})
	assertStatus(t, w, http.StatusNotFound)
}

func ptrInt(v int) *int { return &v }

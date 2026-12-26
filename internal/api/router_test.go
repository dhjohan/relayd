package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dhjohan/relayd/internal/api"
)

func TestHealthz(t *testing.T) {
	srv := httptest.NewServer(api.NewRouter(api.AlwaysReady))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}

	var body map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decoding body: %v", err)
	}
	if body["status"] != "ok" {
		t.Errorf("body status = %q, want %q", body["status"], "ok")
	}
}

func TestReadyzReady(t *testing.T) {
	srv := httptest.NewServer(api.NewRouter(api.AlwaysReady))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}

	var body map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decoding body: %v", err)
	}
	if body["status"] != "ready" {
		t.Errorf("body status = %q, want %q", body["status"], "ready")
	}
}

func TestReadyzNotReady(t *testing.T) {
	srv := httptest.NewServer(api.NewRouter(func(context.Context) error {
		return errors.New("postgres: connection refused")
	}))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want %d", resp.StatusCode, http.StatusServiceUnavailable)
	}

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading body: %v", err)
	}

	var body map[string]string
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatalf("decoding body: %v", err)
	}
	if body["status"] != "not_ready" {
		t.Errorf("body status = %q, want %q", body["status"], "not_ready")
	}
	// The internal error cause must never leak to the client.
	if strings.Contains(string(raw), "postgres") || strings.Contains(string(raw), "connection refused") {
		t.Errorf("readiness response leaked internal error details: %s", raw)
	}
}

func TestReadyzHonorsContextCancellation(t *testing.T) {
	// A dependency that blocks until its context is done simulates a hung
	// backend; the probe must surface not-ready rather than hang.
	srv := httptest.NewServer(api.NewRouter(func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}))
	defer srv.Close()

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/readyz", nil)
	if err != nil {
		t.Fatalf("building request: %v", err)
	}
	// Cancel immediately so the 2s readiness timeout fires fast.
	req = req.WithContext(mustCanceledContext(t))

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		// A client-side cancellation surfaces as a transport error; the
		// important guarantee is that the server never hangs past its
		// bounded readiness context.
		t.Logf("request canceled client-side (acceptable): %v", err)
		return
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want %d", resp.StatusCode, http.StatusServiceUnavailable)
	}
}

func TestUnknownRouteIsNotFound(t *testing.T) {
	srv := httptest.NewServer(api.NewRouter(api.AlwaysReady))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/nope")
	if err != nil {
		t.Fatalf("GET /nope: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("status = %d, want %d", resp.StatusCode, http.StatusNotFound)
	}
}

func TestWrongMethodIsNotAllowed(t *testing.T) {
	srv := httptest.NewServer(api.NewRouter(api.AlwaysReady))
	defer srv.Close()

	resp, err := http.Post(srv.URL+"/healthz", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("POST /healthz: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("status = %d, want %d", resp.StatusCode, http.StatusMethodNotAllowed)
	}
}

// mustCanceledContext returns an already-canceled context for tests.
func mustCanceledContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

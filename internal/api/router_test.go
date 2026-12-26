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
	"time"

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

func TestReadyzBoundsHungDependency(t *testing.T) {
	// A dependency that blocks until its context is done simulates a hung
	// backend. The probe must surface not-ready once the server-side
	// readiness deadline fires, rather than pinning the request forever.
	//
	// The client timeout is deliberately well above the server's 2s bound:
	// a timely 503 proves the server bounded the check; a hang would fail
	// here instead of passing vacuously.
	srv := httptest.NewServer(api.NewRouter(func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}))
	defer srv.Close()

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get(srv.URL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want %d", resp.StatusCode, http.StatusServiceUnavailable)
	}

	var body map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decoding body: %v", err)
	}
	if body["status"] != "not_ready" {
		t.Errorf("body status = %q, want %q", body["status"], "not_ready")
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

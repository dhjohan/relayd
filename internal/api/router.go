// Package api exposes relayd's HTTP control-plane surfaces.
//
// Step 1 ships only the health endpoints; the tenant/endpoint/event routes
// land in later steps. Every route is registered on a stdlib ServeMux with
// explicit methods, and the server itself enforces header/read/write/idle
// timeouts (see cmd/relayd).
package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"
)

// maxBodyBytes bounds request bodies on every route (defence in depth).
// Event payloads are capped again at the handler level in later steps.
const maxBodyBytes = 256 << 10 // 256 KiB

// Readiness reports whether the process can serve traffic. A non-nil error
// means "not ready"; the cause is logged server-side and never returned to
// clients, so readiness probes cannot be used to fingerprint internals.
type Readiness func(ctx context.Context) error

// AlwaysReady is a readiness checker that always reports ready. It stands in
// for the real dependency check (database ping) until the store layer lands.
func AlwaysReady(context.Context) error { return nil }

// NewRouter builds the control-plane handler.
func NewRouter(ready Readiness) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", handleHealthz)
	mux.HandleFunc("GET /readyz", handleReadyz(ready))
	return withBodyLimit(mux)
}

// handleHealthz reports process liveness. It never touches dependencies:
// a liveness probe that fails should restart the process, not page anyone.
func handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// handleReadyz reports whether dependencies are reachable. The check runs
// under a bounded context so a hung dependency cannot pin probes forever.
func handleReadyz(ready Readiness) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		if err := ready(ctx); err != nil {
			slog.Error("readiness check failed", "err", err)
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	}
}

// withBodyLimit caps the request body on every route. It is exercised by
// tests once the first body-accepting (POST) route lands.
func withBodyLimit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
		next.ServeHTTP(w, r)
	})
}

// writeJSON emits a JSON response. Encoding failures after headers are sent
// cannot be recovered; the error is deliberately discarded (explicitly, for
// errcheck) because there is no sane recovery path mid-response.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

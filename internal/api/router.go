// Package api exposes relayd's HTTP control-plane surfaces.
//
// Health endpoints (/healthz, /readyz) are unauthenticated. Control-plane
// routes under /v1/ require Bearer authentication (SHA-256 hashed tenant keys).
// Every route enforces a 256 KiB body cap via http.MaxBytesReader.
package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"
)

// maxBodyBytes bounds request bodies on every route (defence in depth).
const maxBodyBytes = 256 << 10 // 256 KiB

// Readiness reports whether the process can serve traffic. A non-nil error
// means "not ready"; the cause is logged server-side and never returned to
// clients, so readiness probes cannot be used to fingerprint internals.
type Readiness func(ctx context.Context) error

// AlwaysReady is a readiness checker that always reports ready.
func AlwaysReady(context.Context) error { return nil }

// NewRouter builds a health-only handler (used by tests that exercise only
// /healthz and /readyz).
func NewRouter(ready Readiness) http.Handler {
	mux := newHealthMux(ready)
	return withBodyLimit(mux)
}

// NewControlPlaneRouter builds the full control-plane handler: unauthenticated
// health probes plus Bearer-authenticated /v1/ routes.
func NewControlPlaneRouter(ready Readiness, deps Deps) http.Handler {
	mux := newHealthMux(ready)

	h := &apiHandlers{
		endpoints:  deps.Endpoints,
		events:     deps.Events,
		deliveries: deps.Deliveries,
	}
	auth := requireAuth(deps.Tenants)

	v1 := http.NewServeMux()
	v1.HandleFunc("POST /v1/endpoints", h.createEndpoint)
	v1.HandleFunc("GET /v1/endpoints", h.listEndpoints)
	v1.HandleFunc("GET /v1/endpoints/{id}", h.getEndpoint)
	v1.HandleFunc("PATCH /v1/endpoints/{id}", h.updateEndpoint)
	v1.HandleFunc("DELETE /v1/endpoints/{id}", h.deleteEndpoint)
	v1.HandleFunc("POST /v1/endpoints/{id}/rotate-secret", h.rotateEndpointSecret)
	v1.HandleFunc("POST /v1/events", h.ingestEvent)
	v1.HandleFunc("GET /v1/events", h.listEvents)
	v1.HandleFunc("GET /v1/events/{id}", h.getEvent)
	v1.HandleFunc("GET /v1/events/{id}/deliveries", h.listEventDeliveries)
	v1.HandleFunc("GET /v1/deliveries", h.listDeliveries)
	v1.HandleFunc("GET /v1/deliveries/{id}/attempts", h.listDeliveryAttempts)

	mux.Handle("/v1/", auth(v1))
	return withBodyLimit(mux)
}

func newHealthMux(ready Readiness) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", handleHealthz)
	mux.HandleFunc("GET /readyz", handleReadyz(ready))
	return mux
}

func handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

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

func withBodyLimit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

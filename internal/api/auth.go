package api

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/http"
	"strings"
)

type tenantIDContextKey struct{}

// withTenantID returns a child context carrying the authenticated tenant id.
func withTenantID(ctx context.Context, tenantID string) context.Context {
	return context.WithValue(ctx, tenantIDContextKey{}, tenantID)
}

func tenantIDFromContext(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(tenantIDContextKey{}).(string)
	return id, ok && id != ""
}

func requireAuth(tenants TenantAuthenticator) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token, ok := parseBearerToken(r.Header.Get("Authorization"))
			if !ok {
				writeUnauthorized(w)
				return
			}

			keyHash := sha256Hex([]byte(token))
			tenant, err := tenants.GetTenantByAPIKeyHash(r.Context(), keyHash)
			if err != nil {
				if errors.Is(err, ErrNotFound) {
					writeUnauthorized(w)
					return
				}
				slog.Error("tenant authentication lookup failed", "err", err)
				writeError(w, http.StatusInternalServerError, "internal error")
				return
			}

			// Constant-time comparison in addition to the indexed lookup.
			if !hmac.Equal([]byte(tenant.APIKeyHash), []byte(keyHash)) {
				writeUnauthorized(w)
				return
			}

			next.ServeHTTP(w, r.WithContext(withTenantID(r.Context(), tenant.ID)))
		})
	}
}

func parseBearerToken(header string) (string, bool) {
	scheme, token, ok := strings.Cut(strings.TrimSpace(header), " ")
	if !ok || !strings.EqualFold(scheme, "bearer") {
		return "", false
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return "", false
	}
	return token, true
}

func sha256Hex(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func writeUnauthorized(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", "Bearer")
	writeError(w, http.StatusUnauthorized, "unauthorized")
}

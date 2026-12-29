// Package store owns relayd's Postgres access: the application connection
// pool, the goose migration runner, and the readiness probe.
//
// Per AGENTS.md, queue state transitions (pending/processing/delivered/
// dead_letter, circuit states) happen only via SQL defined here; no
// ad-hoc UPDATEs elsewhere.
package store

import (
	"errors"
	"regexp"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

var (
	// ErrNotFound means the requested record does not exist, was soft-deleted,
	// or does not belong to the authenticated tenant.
	ErrNotFound = errors.New("store: not found")

	// ErrInvalidInput means a caller-supplied argument failed validation.
	ErrInvalidInput = errors.New("store: invalid input")

	// ErrIdempotencyConflict means an idempotency key was reused with a
	// different raw request payload hash.
	ErrIdempotencyConflict = errors.New("store: idempotency key conflict")
)

var uuidRe = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// normalizeUUID trims and lowercases a UUID string. Canonical lowercase form
// is critical because AES-256-GCM AAD binds endpoint secrets to id::text;
// an uppercase UUID from a URL path would otherwise fail authentication when
// opened against Postgres's lowercase uuid::text output.
func normalizeUUID(id string) (string, bool) {
	s := strings.ToLower(strings.TrimSpace(id))
	if !uuidRe.MatchString(s) {
		return "", false
	}
	return s, true
}

func pgCode(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

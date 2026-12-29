package store

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Event is the stored record metadata returned on ingest.
type Event struct {
	ID             string
	TenantID       string
	EventType      string
	IdempotencyKey string
	CreatedAt      time.Time
}

// EventStore persists ingested events with per-tenant idempotency.
// Delivery fan-out lands in Step 5 inside the same transaction.
type EventStore struct {
	pool *pgxpool.Pool
}

// NewEventStore constructs an EventStore backed by pool.
func NewEventStore(pool *pgxpool.Pool) *EventStore {
	return &EventStore{pool: pool}
}

// HashPayload returns the lowercase SHA-256 hex digest of raw request bytes.
func HashPayload(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// Ingest inserts a new event atomically via ON CONFLICT DO NOTHING (never
// check-then-insert). It returns:
//   - (event, true, nil) when a new row was created (HTTP 202),
//   - (event, false, nil) when the key already exists with the same hash (HTTP 200),
//   - (Event{}, false, ErrIdempotencyConflict) when the key exists with a different hash (HTTP 409).
func (s *EventStore) Ingest(ctx context.Context, tenantID, eventType, idempotencyKey string, payload json.RawMessage, payloadHash string) (Event, bool, error) {
	tid, ok := normalizeUUID(tenantID)
	if !ok {
		return Event{}, false, ErrNotFound
	}
	et := strings.TrimSpace(eventType)
	if et == "" {
		return Event{}, false, fmt.Errorf("%w: event_type must not be empty", ErrInvalidInput)
	}
	idem := strings.TrimSpace(idempotencyKey)
	if idem == "" {
		return Event{}, false, fmt.Errorf("%w: idempotency key must not be empty", ErrInvalidInput)
	}
	if len(bytes.TrimSpace(payload)) == 0 || bytes.Equal(bytes.TrimSpace(payload), []byte("null")) {
		return Event{}, false, fmt.Errorf("%w: payload must be a non-null JSON value", ErrInvalidInput)
	}
	// Postgres jsonb rejects NUL bytes inside JSON values.
	if bytes.ContainsRune(payload, 0) {
		return Event{}, false, fmt.Errorf("%w: payload must not contain NUL bytes", ErrInvalidInput)
	}
	if len(payloadHash) != 64 {
		return Event{}, false, fmt.Errorf("%w: payload_hash must be 64 hex chars", ErrInvalidInput)
	}

	var ev Event
	err := s.pool.QueryRow(ctx, `
		INSERT INTO events (tenant_id, event_type, payload, payload_hash, idempotency_key)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
		RETURNING id::text, tenant_id::text, event_type, idempotency_key, created_at`,
		tid, et, []byte(payload), payloadHash, idem,
	).Scan(&ev.ID, &ev.TenantID, &ev.EventType, &ev.IdempotencyKey, &ev.CreatedAt)
	if err == nil {
		return ev, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		code := pgCode(err)
		if code == "22P02" || code == "22P05" {
			return Event{}, false, fmt.Errorf("%w: invalid jsonb payload", ErrInvalidInput)
		}
		return Event{}, false, fmt.Errorf("insert event: %w", err)
	}

	// Conflict path: re-fetch the winning row and compare raw body hashes.
	var existingHash string
	err = s.pool.QueryRow(ctx, `
		SELECT id::text, tenant_id::text, event_type, payload_hash, idempotency_key, created_at
		FROM events
		WHERE tenant_id = $1 AND idempotency_key = $2`,
		tid, idem,
	).Scan(&ev.ID, &ev.TenantID, &ev.EventType, &existingHash, &ev.IdempotencyKey, &ev.CreatedAt)
	if err != nil {
		return Event{}, false, fmt.Errorf("fetch conflicting event: %w", err)
	}
	if !hmac.Equal([]byte(existingHash), []byte(payloadHash)) {
		return Event{}, false, ErrIdempotencyConflict
	}
	return ev, false, nil
}

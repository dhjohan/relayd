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

// Event is the stored record metadata returned on ingest. Payload is only
// populated by Get (event detail); ingest responses never carry it.
type Event struct {
	ID             string
	TenantID       string
	EventType      string
	IdempotencyKey string
	CreatedAt      time.Time
	Payload        json.RawMessage
}

// EventStore persists ingested events with per-tenant idempotency and fans a
// new event out into one delivery per subscribed endpoint inside the same
// transaction (transactional outbox).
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

// fanOutSQL creates one delivery per subscribed endpoint for a newly created
// event. An endpoint subscribes when its event_types array contains the event
// type or is empty (empty means "all event types"). webhook_id is
// 'msg_' + 32 hex chars from a fresh gen_random_uuid() per row: dot-free
// (crypto.Signer.Signature rejects ids containing '.') and stable per
// delivery, never per attempt. ON CONFLICT keeps the unique
// (event_id, endpoint_id) guarantee even if fan-out ever runs twice.
const fanOutSQL = `
	INSERT INTO deliveries (tenant_id, event_id, endpoint_id, webhook_id)
	SELECT $1, $2, e.id, 'msg_' || replace(gen_random_uuid()::text, '-', '')
	FROM endpoints e
	WHERE e.tenant_id = $1
	  AND e.enabled
	  AND e.deleted_at IS NULL
	  AND ($3 = ANY(e.event_types) OR cardinality(e.event_types) = 0)
	ON CONFLICT (event_id, endpoint_id) DO NOTHING`

// Ingest inserts a new event and, only when that insert actually created a
// row, fans the event out into deliveries — all inside one Postgres
// transaction. It returns:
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

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Event{}, false, fmt.Errorf("begin ingest transaction: %w", err)
	}
	// Rollback is a no-op after a successful Commit; it keeps the deferred
	// cleanup cheap on every exit path.
	defer func() { _ = tx.Rollback(ctx) }()

	var ev Event
	err = tx.QueryRow(ctx, `
		INSERT INTO events (tenant_id, event_type, payload, payload_hash, idempotency_key)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
		RETURNING id::text, tenant_id::text, event_type, idempotency_key, created_at`,
		tid, et, []byte(payload), payloadHash, idem,
	).Scan(&ev.ID, &ev.TenantID, &ev.EventType, &ev.IdempotencyKey, &ev.CreatedAt)
	if err == nil {
		// New event row: fan out inside the same transaction so the event
		// and its deliveries commit (or vanish) together.
		if _, fanErr := tx.Exec(ctx, fanOutSQL, tid, ev.ID, et); fanErr != nil {
			return Event{}, false, fmt.Errorf("fan out deliveries: %w", fanErr)
		}
		if err := tx.Commit(ctx); err != nil {
			return Event{}, false, fmt.Errorf("commit ingest transaction: %w", err)
		}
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
	err = tx.QueryRow(ctx, `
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
	// Idempotent replay: no writes were made, so the deferred rollback
	// discards the empty transaction.
	return ev, false, nil
}

// Get fetches one event owned by tenantID, including its payload. The payload
// is sensitive customer data: handlers must never log it.
func (s *EventStore) Get(ctx context.Context, tenantID, eventID string) (Event, error) {
	tid, ok := normalizeUUID(tenantID)
	if !ok {
		return Event{}, ErrNotFound
	}
	eid, ok := normalizeUUID(eventID)
	if !ok {
		return Event{}, ErrNotFound
	}

	var ev Event
	err := s.pool.QueryRow(ctx, `
		SELECT id::text, tenant_id::text, event_type, idempotency_key, created_at, payload
		FROM events
		WHERE id = $1 AND tenant_id = $2`,
		eid, tid,
	).Scan(&ev.ID, &ev.TenantID, &ev.EventType, &ev.IdempotencyKey, &ev.CreatedAt, &ev.Payload)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Event{}, ErrNotFound
		}
		return Event{}, fmt.Errorf("get event: %w", err)
	}
	return ev, nil
}

// List returns events for tenantID ordered by (created_at DESC, id DESC)
// using keyset pagination (never OFFSET).
func (s *EventStore) List(ctx context.Context, tenantID string, limit int, cursor *EndpointCursor) ([]Event, *EndpointCursor, error) {
	tid, ok := normalizeUUID(tenantID)
	if !ok {
		return nil, nil, ErrNotFound
	}
	if limit <= 0 {
		limit = DefaultListLimit
	}
	if limit > MaxListLimit {
		limit = MaxListLimit
	}
	fetch := limit + 1

	var (
		rows pgx.Rows
		err  error
	)
	if cursor == nil {
		rows, err = s.pool.Query(ctx, `
			SELECT id::text, tenant_id::text, event_type, idempotency_key, created_at
			FROM events
			WHERE tenant_id = $1
			ORDER BY created_at DESC, id DESC
			LIMIT $2`,
			tid, fetch,
		)
	} else {
		cid, ok := normalizeUUID(cursor.ID)
		if !ok {
			return nil, nil, fmt.Errorf("%w: invalid cursor id", ErrInvalidInput)
		}
		rows, err = s.pool.Query(ctx, `
			SELECT id::text, tenant_id::text, event_type, idempotency_key, created_at
			FROM events
			WHERE tenant_id = $1
			  AND (created_at, id) < ($2, $3::uuid)
			ORDER BY created_at DESC, id DESC
			LIMIT $4`,
			tid, cursor.CreatedAt.UTC(), cid, fetch,
		)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("list events: %w", err)
	}
	defer rows.Close()

	out := make([]Event, 0, fetch)
	for rows.Next() {
		var ev Event
		if err := rows.Scan(&ev.ID, &ev.TenantID, &ev.EventType, &ev.IdempotencyKey, &ev.CreatedAt); err != nil {
			return nil, nil, fmt.Errorf("scan event: %w", err)
		}
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("iterate events: %w", err)
	}

	var next *EndpointCursor
	if len(out) > limit {
		out = out[:limit]
		last := out[limit-1]
		next = &EndpointCursor{
			CreatedAt: last.CreatedAt.UTC(),
			ID:        last.ID,
		}
	}
	return out, next, nil
}

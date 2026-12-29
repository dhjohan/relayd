package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Delivery is the public view of a deliveries row. Queue-state columns the
// worker owns (locked_by, lease_until) are intentionally absent: readers of
// this store never mutate or inspect lease internals.
type Delivery struct {
	ID             string
	TenantID       string
	EventID        string
	EndpointID     string
	WebhookID      string
	Status         string
	AttemptCount   int
	MaxAttempts    int
	NextAttemptAt  time.Time
	IsRetry        bool
	LastHTTPStatus *int
	CreatedAt      time.Time
	DeliveredAt    *time.Time
}

// DeliveryAttempt is one immutable audit row from delivery_attempts.
type DeliveryAttempt struct {
	ID              string
	DeliveryID      string
	AttemptNum      int
	HTTPStatus      *int
	ErrorCode       string
	ResponseSnippet string
	LatencyMS       *int
	AttemptedAt     time.Time
}

// DeliveryStore exposes tenant-scoped, read-only views of the delivery queue
// and its attempt audit log. Status transitions happen only via the worker's
// SQL (a later step); this store never writes.
type DeliveryStore struct {
	pool *pgxpool.Pool
}

// NewDeliveryStore constructs a DeliveryStore backed by pool.
func NewDeliveryStore(pool *pgxpool.Pool) *DeliveryStore {
	return &DeliveryStore{pool: pool}
}

const deliverySelectCols = `
	id::text, tenant_id::text, event_id::text, endpoint_id::text, webhook_id,
	status, attempt_count, max_attempts, next_attempt_at, is_retry,
	last_http_status, created_at, delivered_at`

func scanDelivery(row pgx.Row) (Delivery, error) {
	var d Delivery
	err := row.Scan(
		&d.ID, &d.TenantID, &d.EventID, &d.EndpointID, &d.WebhookID,
		&d.Status, &d.AttemptCount, &d.MaxAttempts, &d.NextAttemptAt, &d.IsRetry,
		&d.LastHTTPStatus, &d.CreatedAt, &d.DeliveredAt,
	)
	if err != nil {
		return Delivery{}, err
	}
	return d, nil
}

const attemptSelectCols = `
	id::text, delivery_id::text, attempt_num, http_status, error_code,
	response_snippet, latency_ms, attempted_at`

func scanDeliveryAttempt(row pgx.Row) (DeliveryAttempt, error) {
	var a DeliveryAttempt
	err := row.Scan(
		&a.ID, &a.DeliveryID, &a.AttemptNum, &a.HTTPStatus, &a.ErrorCode,
		&a.ResponseSnippet, &a.LatencyMS, &a.AttemptedAt,
	)
	if err != nil {
		return DeliveryAttempt{}, err
	}
	return a, nil
}

// List returns deliveries for tenantID ordered by (created_at DESC, id DESC)
// using keyset pagination (never OFFSET).
func (s *DeliveryStore) List(ctx context.Context, tenantID string, limit int, cursor *EndpointCursor) ([]Delivery, *EndpointCursor, error) {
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
			SELECT `+deliverySelectCols+`
			FROM deliveries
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
			SELECT `+deliverySelectCols+`
			FROM deliveries
			WHERE tenant_id = $1
			  AND (created_at, id) < ($2, $3::uuid)
			ORDER BY created_at DESC, id DESC
			LIMIT $4`,
			tid, cursor.CreatedAt.UTC(), cid, fetch,
		)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("list deliveries: %w", err)
	}
	defer rows.Close()

	out, next, err := collectDeliveries(rows, limit)
	if err != nil {
		return nil, nil, fmt.Errorf("iterate deliveries: %w", err)
	}
	return out, next, nil
}

// ListByEvent returns deliveries for one event owned by tenantID. A missing
// or cross-tenant event is ErrNotFound (404), never an empty list, so clients
// cannot probe for event ids across tenants.
func (s *DeliveryStore) ListByEvent(ctx context.Context, tenantID, eventID string, limit int, cursor *EndpointCursor) ([]Delivery, *EndpointCursor, error) {
	tid, ok := normalizeUUID(tenantID)
	if !ok {
		return nil, nil, ErrNotFound
	}
	eid, ok := normalizeUUID(eventID)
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

	var exists string
	err := s.pool.QueryRow(ctx, `
		SELECT id::text FROM events WHERE id = $1 AND tenant_id = $2`,
		eid, tid,
	).Scan(&exists)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil, ErrNotFound
		}
		return nil, nil, fmt.Errorf("check event ownership: %w", err)
	}

	var (
		rows pgx.Rows
		qErr error
	)
	if cursor == nil {
		rows, qErr = s.pool.Query(ctx, `
			SELECT `+deliverySelectCols+`
			FROM deliveries
			WHERE tenant_id = $1 AND event_id = $2
			ORDER BY created_at DESC, id DESC
			LIMIT $3`,
			tid, eid, fetch,
		)
	} else {
		cid, ok := normalizeUUID(cursor.ID)
		if !ok {
			return nil, nil, fmt.Errorf("%w: invalid cursor id", ErrInvalidInput)
		}
		rows, qErr = s.pool.Query(ctx, `
			SELECT `+deliverySelectCols+`
			FROM deliveries
			WHERE tenant_id = $1 AND event_id = $2
			  AND (created_at, id) < ($3, $4::uuid)
			ORDER BY created_at DESC, id DESC
			LIMIT $5`,
			tid, eid, cursor.CreatedAt.UTC(), cid, fetch,
		)
	}
	if qErr != nil {
		return nil, nil, fmt.Errorf("list event deliveries: %w", qErr)
	}
	defer rows.Close()

	out, next, err := collectDeliveries(rows, limit)
	if err != nil {
		return nil, nil, fmt.Errorf("iterate event deliveries: %w", err)
	}
	return out, next, nil
}

// ListAttempts returns the immutable attempt audit for one delivery, oldest
// first (attempt_num ASC). A missing or cross-tenant delivery is ErrNotFound
// (404); an existing delivery with no attempts yet returns an empty slice.
func (s *DeliveryStore) ListAttempts(ctx context.Context, tenantID, deliveryID string) ([]DeliveryAttempt, error) {
	tid, ok := normalizeUUID(tenantID)
	if !ok {
		return nil, ErrNotFound
	}
	did, ok := normalizeUUID(deliveryID)
	if !ok {
		return nil, ErrNotFound
	}

	var exists string
	err := s.pool.QueryRow(ctx, `
		SELECT id::text FROM deliveries WHERE id = $1 AND tenant_id = $2`,
		did, tid,
	).Scan(&exists)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("check delivery ownership: %w", err)
	}

	rows, err := s.pool.Query(ctx, `
		SELECT `+attemptSelectCols+`
		FROM delivery_attempts
		WHERE delivery_id = $1
		ORDER BY attempt_num ASC`,
		did,
	)
	if err != nil {
		return nil, fmt.Errorf("list delivery attempts: %w", err)
	}
	defer rows.Close()

	out := make([]DeliveryAttempt, 0, 8)
	for rows.Next() {
		a, err := scanDeliveryAttempt(rows)
		if err != nil {
			return nil, fmt.Errorf("scan delivery attempt: %w", err)
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate delivery attempts: %w", err)
	}
	return out, nil
}

// collectDeliveries drains rows into at most limit deliveries and derives the
// next keyset cursor from the last kept row when more rows exist.
func collectDeliveries(rows pgx.Rows, limit int) ([]Delivery, *EndpointCursor, error) {
	out := make([]Delivery, 0, limit+1)
	for rows.Next() {
		d, err := scanDelivery(rows)
		if err != nil {
			return nil, nil, err
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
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

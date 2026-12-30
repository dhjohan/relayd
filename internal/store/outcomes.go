package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DefaultRetryDelay is the fixed delay a failed delivery waits before its next
// attempt. Phase-4 semantics; Step 8a replaces it with full-jitter backoff and
// honors the receiver's Retry-After.
const DefaultRetryDelay = 5 * time.Second

// AttemptResult records one executed send attempt and drives the delivery's
// state transition. AttemptNum is the attempt number that was executed (the
// claim's post-increment attempt_count); HTTPStatus is nil when the attempt
// failed before a response existed.
type AttemptResult struct {
	DeliveryID string
	WorkerID   string
	AttemptNum int
	HTTPStatus *int
	ErrorCode  string
	Snippet    string
	LatencyMS  int
}

// OutcomeStore records send attempts and owns the processing -> delivered /
// pending / dead_letter transitions. Like the claim, every transition is
// lease-guarded: it applies only while the calling worker still holds the
// delivery's lease, so a worker that lost its lease (expired, reaped, and
// re-claimed elsewhere) can never clobber the new owner's state. The attempt
// row is recorded regardless — the attempt happened, and the audit log is a
// factual record, not a claim on the queue state.
type OutcomeStore struct {
	pool *pgxpool.Pool
}

// NewOutcomeStore constructs an OutcomeStore backed by pool.
func NewOutcomeStore(pool *pgxpool.Pool) *OutcomeStore {
	return &OutcomeStore{pool: pool}
}

func validateAttempt(r AttemptResult) error {
	if _, ok := normalizeUUID(r.DeliveryID); !ok {
		return fmt.Errorf("%w: delivery id must be a uuid", ErrInvalidInput)
	}
	if r.WorkerID == "" {
		return fmt.Errorf("%w: worker id must not be empty", ErrInvalidInput)
	}
	if r.AttemptNum < 1 {
		return fmt.Errorf("%w: attempt number must be at least 1", ErrInvalidInput)
	}
	return nil
}

// recordAttemptSQL inserts the attempt row idempotently (a worker that retries
// the same Complete/Reschedule call after a network blip re-records the same
// attempt instead of failing the unique constraint) and returns its delivery
// id for the outer UPDATE.
const recordAttemptSQL = `
INSERT INTO delivery_attempts
    (delivery_id, attempt_num, http_status, error_code, response_snippet, latency_ms)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (delivery_id, attempt_num) DO UPDATE
SET http_status     = EXCLUDED.http_status,
    error_code      = EXCLUDED.error_code,
    response_snippet= EXCLUDED.response_snippet,
    latency_ms      = EXCLUDED.latency_ms,
    attempted_at    = now()
RETURNING delivery_id`

// Complete records the attempt and marks the delivery delivered. It returns
// ErrLeaseLost when the calling worker no longer holds the lease; the attempt
// row is recorded either way.
func (s *OutcomeStore) Complete(ctx context.Context, r AttemptResult) error {
	if err := validateAttempt(r); err != nil {
		return err
	}
	var id string
	err := s.pool.QueryRow(ctx, `
		WITH a AS (`+recordAttemptSQL+`)
		UPDATE deliveries d
		SET status          = 'delivered',
		    delivered_at    = now(),
		    last_http_status = $3,
		    lease_until     = NULL,
		    locked_by       = NULL
		FROM a
		WHERE d.id = a.delivery_id
		  AND d.status = 'processing'
		  AND d.locked_by = $7
		RETURNING d.id::text`,
		r.DeliveryID, r.AttemptNum, r.HTTPStatus, r.ErrorCode, r.Snippet, r.LatencyMS, r.WorkerID,
	).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrLeaseLost
	}
	if err != nil {
		return fmt.Errorf("complete delivery: %w", err)
	}
	return nil
}

// Reschedule records the attempt and requeues the delivery: pending with a
// fixed retry delay and is_retry set (the fair claim then orders it after
// fresh traffic), or dead_letter when this attempt exhausted max_attempts —
// otherwise an exhausted pending row would be unclaimable and unreapable
// forever. The returned string is the new status ("pending" or
// "dead_letter"). ErrLeaseLost semantics match Complete.
func (s *OutcomeStore) Reschedule(ctx context.Context, r AttemptResult, delay time.Duration) (string, error) {
	if err := validateAttempt(r); err != nil {
		return "", err
	}
	if delay < 0 {
		return "", fmt.Errorf("%w: retry delay must not be negative", ErrInvalidInput)
	}
	if delay > 24*time.Hour {
		return "", fmt.Errorf("%w: retry delay must not exceed 24h", ErrInvalidInput)
	}
	var status string
	err := s.pool.QueryRow(ctx, `
		WITH a AS (`+recordAttemptSQL+`)
		UPDATE deliveries d
		SET status          = CASE WHEN d.attempt_count >= d.max_attempts
		                           THEN 'dead_letter' ELSE 'pending' END,
		    is_retry        = true,
		    next_attempt_at = now() + ($8 * interval '1 second'),
		    last_http_status = $3,
		    lease_until     = NULL,
		    locked_by       = NULL
		FROM a
		WHERE d.id = a.delivery_id
		  AND d.status = 'processing'
		  AND d.locked_by = $7
		RETURNING d.status`,
		r.DeliveryID, r.AttemptNum, r.HTTPStatus, r.ErrorCode, r.Snippet, r.LatencyMS, r.WorkerID,
		int(delay/time.Second),
	).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrLeaseLost
	}
	if err != nil {
		return "", fmt.Errorf("reschedule delivery: %w", err)
	}
	return status, nil
}

// Release returns claimed-but-unstarted deliveries to pending so another
// worker can take them immediately instead of waiting out the lease. It is the
// graceful-shutdown path: attempt_count is decremented because no attempt was
// executed for these rows (the claim's increment reserved the attempt number,
// and the reaper's dead-letter threshold counts executed attempts). Rows whose
// lease the worker no longer holds are left untouched.
func (s *OutcomeStore) Release(ctx context.Context, deliveryIDs []string, workerID string) (int64, error) {
	if workerID == "" {
		return 0, fmt.Errorf("%w: worker id must not be empty", ErrInvalidInput)
	}
	ids := make([]string, 0, len(deliveryIDs))
	for _, id := range deliveryIDs {
		nid, ok := normalizeUUID(id)
		if !ok {
			return 0, fmt.Errorf("%w: delivery id must be a uuid", ErrInvalidInput)
		}
		ids = append(ids, nid)
	}
	if len(ids) == 0 {
		return 0, nil
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE deliveries
		SET status          = 'pending',
		    lease_until     = NULL,
		    locked_by       = NULL,
		    next_attempt_at = now(),
		    attempt_count   = attempt_count - 1
		WHERE id = ANY($1::uuid[])
		  AND status = 'processing'
		  AND locked_by = $2`,
		ids, workerID,
	)
	if err != nil {
		return 0, fmt.Errorf("release deliveries: %w", err)
	}
	return tag.RowsAffected(), nil
}

// ReapExpiredLeases reclaims deliveries whose processing lease expired — the
// recovery path for workers that died mid-send (crash, kill -9, network
// partition). Exhausted deliveries become dead_letter; the rest return to
// pending with a short fixed delay. This is what makes the queue
// at-least-once: no delivery can be stranded in processing forever.
func (s *OutcomeStore) ReapExpiredLeases(ctx context.Context) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE deliveries
		SET status          = CASE WHEN attempt_count >= max_attempts
		                           THEN 'dead_letter' ELSE 'pending' END,
		    lease_until     = NULL,
		    locked_by       = NULL,
		    next_attempt_at = now() + interval '5 seconds'
		WHERE status = 'processing'
		  AND lease_until < now()`,
	)
	if err != nil {
		return 0, fmt.Errorf("reap expired leases: %w", err)
	}
	return tag.RowsAffected(), nil
}

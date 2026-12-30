package store

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// DefaultClaimLease is how long a claimed delivery stays 'processing'
	// without a result. The lease reaper (a later step) reclaims rows whose
	// lease has expired, so a crashed worker cannot strand deliveries.
	DefaultClaimLease = 30 * time.Second

	// DefaultClaimBatch and MaxClaimBatch bound how many deliveries one
	// Claim call may take.
	DefaultClaimBatch = 50
	MaxClaimBatch     = 500
)

// ClaimedDelivery is one delivery a worker claimed: the queue fields needed to
// send and audit the attempt, plus the endpoint metadata required to sign it
// (secrets stay encrypted; the worker decrypts with the crypto envelope).
type ClaimedDelivery struct {
	ID            string
	TenantID      string
	EventID       string
	EndpointID    string
	WebhookID     string
	AttemptCount  int // post-increment: the attempt number being executed
	MaxAttempts   int
	NextAttemptAt time.Time // when this attempt became due (value at claim time)
	IsRetry       bool      // false = first attempt of a fresh fan-out
	// Endpoint metadata, decryption-ready.
	EndpointURL         string
	SecretEnc           []byte
	PrevSecretEnc       []byte
	PrevSecretExpiresAt *time.Time
}

// ClaimStore is the only writer of the pending -> processing transition.
// Completing a delivery (delivered / reschedule / dead_letter) and the lease
// reaper are later steps; they too must go through SQL defined in this
// package (AGENTS.md) — no ad-hoc queue-state UPDATEs elsewhere.
type ClaimStore struct {
	pool *pgxpool.Pool
}

// NewClaimStore constructs a ClaimStore backed by pool.
func NewClaimStore(pool *pgxpool.Pool) *ClaimStore {
	return &ClaimStore{pool: pool}
}

// Claim atomically takes up to limit pending deliveries that are due and marks
// them 'processing' with a lease and the worker's identity.
//
// Fairness: candidates are ranked per endpoint (first attempts before retries,
// then oldest due first) and capped by each endpoint's remaining concurrency
// (max_concurrency minus rows currently processing). The batch is taken
// round-robin across endpoints (rank 1 everywhere before rank 2), so a
// backlog on one endpoint cannot starve the others. Rows locked by a
// concurrent claimer are skipped, never waited on; rows claimed but not yet
// committed stay 'pending' to readers, and the lock + SKIP LOCKED is what
// turns the claim into a zero-double-claim guarantee.
//
// Eligibility (endpoints): enabled and not soft-deleted, and the circuit
// breaker is not blocking:
//   - closed:                      normal
//   - open:                         cooldown expired (circuit_open_until <= now());
//     the probe is sent by whoever claims (Step 8a flips it to half_open at
//     claim time)
//   - half_open:                    probe lease missing or expired
//     (half_open_until <= now()) — the probe worker died and the endpoint
//     must not wedge. While the probe lease is still active, the endpoint
//     stays silent so one probe per cluster proceeds at a time.
//
// The deliveries themselves must be due (next_attempt_at <= now()) and
// unexhausted (attempt_count < max_attempts) — exhausted rows are dead-letter
// or pending-for-reaper business, never claimable.
//
// workerID identifies the claiming worker in deliveries.locked_by; it must be
// non-empty. limit <= 0 uses DefaultClaimBatch; values above MaxClaimBatch are
// clamped to MaxClaimBatch.
func (s *ClaimStore) Claim(ctx context.Context, workerID string, limit int) ([]ClaimedDelivery, error) {
	wid := strings.TrimSpace(workerID)
	if wid == "" {
		return nil, fmt.Errorf("%w: worker id must not be empty", ErrInvalidInput)
	}
	if limit <= 0 {
		limit = DefaultClaimBatch
	}
	if limit > MaxClaimBatch {
		limit = MaxClaimBatch
	}

	rows, err := s.pool.Query(ctx, claimSQL, limit, int(DefaultClaimLease/time.Second), wid)
	if err != nil {
		return nil, fmt.Errorf("claim deliveries: %w", err)
	}
	defer rows.Close()

	out := make([]ClaimedDelivery, 0, limit)
	for rows.Next() {
		var c ClaimedDelivery
		if err := rows.Scan(
			&c.ID, &c.TenantID, &c.EventID, &c.EndpointID, &c.WebhookID,
			&c.AttemptCount, &c.MaxAttempts, &c.NextAttemptAt, &c.IsRetry,
			&c.EndpointURL, &c.SecretEnc, &c.PrevSecretEnc, &c.PrevSecretExpiresAt,
		); err != nil {
			return nil, fmt.Errorf("scan claimed delivery: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate claimed deliveries: %w", err)
	}
	return out, nil
}

// claimSQL is the single atomic claim statement: filter eligible endpoints,
// rank deliveries per endpoint, cap by remaining concurrency, lock the pick
// with SKIP LOCKED, and flip it to 'processing' with a lease. The CTEs are
// intentionally ordered so the locking clause runs inside the statement:
// holding a row lock for the duration of the UPDATE is what makes a
// double-claim impossible under concurrent workers.
const claimSQL = `
WITH ranked AS (
    SELECT d.id AS delivery_id,
           d.endpoint_id,
           e.max_concurrency,
           ROW_NUMBER() OVER (
               PARTITION BY d.endpoint_id
               ORDER BY d.is_retry ASC, d.next_attempt_at ASC, d.id ASC
           ) AS rn
    FROM deliveries d
    JOIN endpoints e ON e.id = d.endpoint_id
    WHERE d.status = 'pending'
      AND d.next_attempt_at <= now()
      AND d.attempt_count < d.max_attempts
      AND e.enabled
      AND e.deleted_at IS NULL
      AND (
            e.circuit_state = 'closed'
         OR (e.circuit_state = 'open'
             AND (e.circuit_open_until IS NULL OR e.circuit_open_until <= now()))
         OR (e.circuit_state = 'half_open'
             AND (e.half_open_until IS NULL OR e.half_open_until <= now()))
      )
),
inflight AS (
    SELECT endpoint_id, count(*) AS n
    FROM deliveries
    WHERE status = 'processing'
    GROUP BY endpoint_id
),
picked AS (
    SELECT r.delivery_id
    FROM ranked r
    LEFT JOIN inflight f ON f.endpoint_id = r.endpoint_id
    WHERE r.rn <= greatest(r.max_concurrency - coalesce(f.n, 0), 0)
    ORDER BY r.rn ASC, r.endpoint_id ASC
    LIMIT $1
),
claimed AS (
    SELECT d.id
    FROM deliveries d
    JOIN picked p ON p.delivery_id = d.id
    FOR UPDATE OF d SKIP LOCKED
)
UPDATE deliveries d
SET status = 'processing',
    lease_until = now() + ($2 * interval '1 second'),
    locked_by = $3,
    attempt_count = attempt_count + 1
FROM claimed c, endpoints e
WHERE d.id = c.id AND e.id = d.endpoint_id
RETURNING d.id::text, d.tenant_id::text, d.event_id::text, d.endpoint_id::text,
          d.webhook_id, d.attempt_count, d.max_attempts, d.next_attempt_at,
          d.is_retry, e.url, e.secret_enc, e.prev_secret_enc,
          e.prev_secret_expires_at`

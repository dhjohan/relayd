-- +goose Up

-- Initial schema: tenants own endpoints and events; an event fans out into
-- one delivery per subscribed endpoint; each delivery is retried and audited
-- through delivery_attempts. Queue state (deliveries.status) transitions
-- happen only via SQL in internal/store (AGENTS.md).
--
-- deliveries carries the four partial indexes the claim, lease-reaper, and
-- DLQ queries read; keeping them partial is what makes claiming fast with
-- millions of delivered rows.

CREATE TABLE tenants (
    id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name         text NOT NULL CHECK (name <> ''),
    -- SHA-256 hex of the tenant's API key; the plaintext key is shown once
    -- at creation and never stored (API auth, a later step).
    api_key_hash text NOT NULL UNIQUE CHECK (api_key_hash ~ '^[0-9a-f]{64}$'),
    created_at   timestamptz NOT NULL DEFAULT now()
);

-- Endpoints are webhook targets owned by a tenant. They are soft-deleted
-- (deleted_at) so in-flight deliveries keep a valid FK target; there is no
-- cascade from tenants (deleting a tenant is a separate, explicit operation).
CREATE TABLE endpoints (
    id         uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id  uuid NOT NULL REFERENCES tenants (id),
    url        text NOT NULL
        CHECK (url ~ '^https?://' AND octet_length(url) <= 2048),
    -- AES-256-GCM envelope of the signing secret (internal/crypto, a later
    -- step). The AAD binds the ciphertext to this endpoint's id, so a row
    -- cannot be swapped under another's secret.
    secret_enc bytea NOT NULL,
    -- Dual-secret rotation: while prev_secret_expires_at > now(), senders
    -- emit both signatures (Standard Webhooks allows multiple v1 tokens),
    -- so receivers can adopt a new secret without a downtime window.
    prev_secret_enc        bytea,
    prev_secret_expires_at timestamptz,
    -- Subscription filter: an empty array means "all event types"; the
    -- fan-out matches with ($2 = ANY(event_types) OR cardinality(...) = 0).
    event_types text[] NOT NULL DEFAULT '{}',
    -- Fair-claim cap: at most this many deliveries per endpoint in flight
    -- (the claim query, a later step, partitions by endpoint against it).
    max_concurrency integer NOT NULL DEFAULT 5 CHECK (max_concurrency >= 1),
    enabled boolean NOT NULL DEFAULT true,
    -- Shared circuit breaker (a later step). circuit_open_until bounds the
    -- open window; half_open_until leases the probe window — a time-bounded
    -- probe cannot wedge the way an in-flight flag would if its worker dies.
    -- Both are NULL unless the matching state is active.
    circuit_state text NOT NULL DEFAULT 'closed'
        CHECK (circuit_state IN ('closed', 'open', 'half_open')),
    circuit_open_until timestamptz,
    half_open_until    timestamptz,
    consecutive_failures integer NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
    created_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz
);

-- Active-endpoint listings per tenant (the common control-plane query).
CREATE INDEX endpoints_tenant_idx ON endpoints (tenant_id, created_at)
    WHERE deleted_at IS NULL;

-- Events are ingested payloads. Idempotency is per tenant: replaying the
-- same (tenant_id, idempotency_key) with the same payload_hash returns the
-- original event; a different hash is a conflict (the API enforces that
-- policy in a later step; the unique index is its backstop). The 256 KiB
-- body cap is enforced at the API layer (http.MaxBytesReader), not here.
CREATE TABLE events (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       uuid NOT NULL REFERENCES tenants (id),
    event_type      text NOT NULL CHECK (event_type <> ''),
    payload         jsonb NOT NULL,
    -- SHA-256 hex of the raw request body at ingest, for the conflict
    -- check above.
    payload_hash    text NOT NULL CHECK (payload_hash ~ '^[0-9a-f]{64}$'),
    idempotency_key text NOT NULL CHECK (idempotency_key <> ''),
    created_at      timestamptz NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, idempotency_key)
);

-- Deliveries are the queue: one row per (event, endpoint), claimed by
-- workers with FOR UPDATE SKIP LOCKED (a later step). webhook_id is stable
-- per delivery — not per attempt — so receivers can dedupe retries against
-- the Standard Webhooks webhook-id header.
CREATE TABLE deliveries (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       uuid NOT NULL REFERENCES tenants (id),
    event_id        uuid NOT NULL REFERENCES events (id),
    endpoint_id     uuid NOT NULL REFERENCES endpoints (id),
    webhook_id      text NOT NULL UNIQUE,
    status          text NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'processing', 'delivered', 'dead_letter')),
    attempt_count   integer NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    max_attempts    integer NOT NULL DEFAULT 8 CHECK (max_attempts >= 1),
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    -- Lease fields: locked_by is the claiming worker's identity; lease_until
    -- bounds how long the claim survives a crashed worker (the reaper, a
    -- later step, reclaims expired leases).
    locked_by text,
    lease_until timestamptz,
    -- False for a first attempt; the fair-claim query orders retries after
    -- fresh work (is_retry ASC) so one endpoint's backlog cannot starve it.
    is_retry boolean NOT NULL DEFAULT false,
    -- Status of the most recent HTTP response, for telemetry (NULL until a
    -- response exists).
    last_http_status integer CHECK (last_http_status BETWEEN 100 AND 599),
    created_at  timestamptz NOT NULL DEFAULT now(),
    delivered_at timestamptz,
    UNIQUE (event_id, endpoint_id)
);

-- The four partial indexes the queue depends on: claim scan (pending, due
-- order), lease reaper (expired leases), per-endpoint in-flight counting
-- (fair claiming), and DLQ browsing (newest first).
CREATE INDEX idx_deliveries_pending
    ON deliveries (next_attempt_at, endpoint_id)
    WHERE status = 'pending';

CREATE INDEX idx_deliveries_processing_lease
    ON deliveries (lease_until)
    WHERE status = 'processing';

CREATE INDEX idx_deliveries_endpoint_inflight
    ON deliveries (endpoint_id)
    WHERE status = 'processing';

CREATE INDEX idx_deliveries_dlq
    ON deliveries (tenant_id, endpoint_id, created_at DESC)
    WHERE status = 'dead_letter';

-- FK indexes: Postgres does not index referencing columns automatically.
-- The event_id FK is covered by UNIQUE (event_id, endpoint_id) above, so it
-- needs no index of its own.
CREATE INDEX deliveries_tenant_idx ON deliveries (tenant_id);
CREATE INDEX deliveries_endpoint_idx ON deliveries (endpoint_id);

-- Immutable audit of every send attempt; one row per (delivery, attempt).
CREATE TABLE delivery_attempts (
    id               uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    delivery_id      uuid NOT NULL REFERENCES deliveries (id),
    attempt_num      integer NOT NULL CHECK (attempt_num >= 1),
    -- NULL when the attempt failed before a response existed.
    http_status      integer CHECK (http_status BETWEEN 100 AND 599),
    error_code       text NOT NULL DEFAULT '',
    response_snippet text NOT NULL DEFAULT '',
    latency_ms       integer CHECK (latency_ms >= 0),
    attempted_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (delivery_id, attempt_num)
);

-- +goose Down
-- Reverse dependency order.
DROP TABLE IF EXISTS delivery_attempts;
DROP TABLE IF EXISTS deliveries;
DROP TABLE IF EXISTS events;
DROP TABLE IF EXISTS endpoints;
DROP TABLE IF EXISTS tenants;

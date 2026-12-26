-- +goose Up

-- Initial schema: tenants own endpoints and events; an event fans out into
-- one delivery per endpoint; each delivery is retried and audited through
-- delivery_attempts. Queue state (deliveries.status) transitions happen only
-- via SQL in internal/store (AGENTS.md).
--
-- updated_at columns carry no triggers: the store sets them explicitly in
-- the same statement that changes the row, keeping every transition visible
-- in one place.

CREATE TABLE tenants (
    id         uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name       text NOT NULL CHECK (name <> ''),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- Endpoints are webhook targets owned by a tenant. They are soft-deleted
-- (deleted_at) so in-flight deliveries keep a valid FK target; there is no
-- cascade from tenants (deleting a tenant is a separate, explicit operation).
CREATE TABLE endpoints (
    id         uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id  uuid NOT NULL REFERENCES tenants (id),
    url        text NOT NULL
        CHECK (url ~ '^https?://' AND octet_length(url) <= 2048),
    description text NOT NULL DEFAULT '',
    -- AES-256-GCM envelope of the signing secret (internal/crypto, later
    -- step). The AAD binds the ciphertext to this endpoint's id, so a row
    -- cannot be swapped under another's secret.
    signing_secret_enc bytea NOT NULL,
    disabled  boolean NOT NULL DEFAULT false,
    -- Shared circuit breaker state (later step). half_open_until leases the
    -- half-open probe window; NULL unless circuit_state = 'half_open'.
    circuit_state text NOT NULL DEFAULT 'closed'
        CHECK (circuit_state IN ('closed', 'open', 'half_open')),
    circuit_opened_at timestamptz,
    half_open_until   timestamptz,
    consecutive_failures integer NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz
);

-- Active-endpoint listings per tenant (the common control-plane query).
CREATE INDEX endpoints_tenant_idx ON endpoints (tenant_id, created_at)
    WHERE deleted_at IS NULL;

-- Half-open probe scan: only rows whose circuit is mid-probe are visited.
CREATE INDEX endpoints_half_open_idx ON endpoints (half_open_until)
    WHERE circuit_state = 'half_open';

-- Events are ingested payloads. Idempotency is per tenant: replaying the
-- same (tenant_id, idempotency_key) with the same payload_hash returns the
-- original event (200); a different hash is a conflict (409). The API
-- enforces that policy in a later step; the unique index is its backstop.
CREATE TABLE events (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       uuid NOT NULL REFERENCES tenants (id),
    event_type      text NOT NULL CHECK (event_type <> ''),
    -- Raw request-body bytes: Standard Webhooks signs the exact bytes
    -- received, and jsonb would normalise them. Capped at the API body
    -- limit (256 KiB) so the queue cannot be flooded with giant payloads.
    payload         bytea NOT NULL CHECK (octet_length(payload) <= 262144),
    -- SHA-256 hex of raw bytes + event_type, for the conflict check above.
    payload_hash    text NOT NULL CHECK (payload_hash ~ '^[0-9a-f]{64}$'),
    idempotency_key text NOT NULL CHECK (idempotency_key <> ''),
    created_at      timestamptz NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, idempotency_key)
);

CREATE INDEX events_tenant_created_idx ON events (tenant_id, created_at);

-- Deliveries are the queue: one row per (event, endpoint), claimed by
-- workers with FOR UPDATE SKIP LOCKED (later step). webhook_id is stable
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
    attempt_num     integer NOT NULL DEFAULT 0 CHECK (attempt_num >= 0),
    max_attempts    integer NOT NULL DEFAULT 10 CHECK (max_attempts >= 1),
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    -- Lease fields: locked_by is the claiming worker's identity; lease_until
    -- bounds how long the claim survives a crashed worker (the reaper, a
    -- later step, reclaims expired leases).
    locked_by text,
    lease_until timestamptz,
    last_error  text NOT NULL DEFAULT '',
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    delivered_at timestamptz,
    UNIQUE (event_id, endpoint_id)
);

-- Queue claim scan: pending deliveries in due order (the SKIP LOCKED query
-- reads exactly this partial index).
CREATE INDEX deliveries_claim_idx ON deliveries (next_attempt_at)
    WHERE status = 'pending';

-- Lease reaper scan: processing rows whose lease has expired.
CREATE INDEX deliveries_lease_idx ON deliveries (lease_until)
    WHERE status = 'processing';

-- Dead-letter / replay surface (later step): recently dead-lettered first.
CREATE INDEX deliveries_dead_letter_idx ON deliveries (updated_at)
    WHERE status = 'dead_letter';

-- FK indexes: Postgres does not index referencing columns automatically.
CREATE INDEX deliveries_event_idx ON deliveries (event_id);
CREATE INDEX deliveries_endpoint_idx ON deliveries (endpoint_id, created_at);

-- Immutable audit of every send attempt; one row per (delivery, attempt).
CREATE TABLE delivery_attempts (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    delivery_id     uuid NOT NULL REFERENCES deliveries (id),
    attempt_num     integer NOT NULL CHECK (attempt_num >= 1),
    requested_at    timestamptz NOT NULL DEFAULT now(),
    -- NULL when the attempt failed before a response existed.
    response_status integer CHECK (response_status BETWEEN 100 AND 599),
    response_body   text NOT NULL DEFAULT '',
    error           text NOT NULL DEFAULT '',
    duration_ms     integer CHECK (duration_ms >= 0),
    UNIQUE (delivery_id, attempt_num)
);

-- +goose Down
-- Reverse dependency order.
DROP TABLE IF EXISTS delivery_attempts;
DROP TABLE IF EXISTS deliveries;
DROP TABLE IF EXISTS events;
DROP TABLE IF EXISTS endpoints;
DROP TABLE IF EXISTS tenants;

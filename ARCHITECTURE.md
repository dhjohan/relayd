# Architecture

Technical reference for **relayd**: a multi-tenant webhook delivery & replay
engine in Go + Postgres. This document is stable reference material — the
system design, dependency set, layout, conventions, schema, and invariants.
Process rules (branches, commits, verification, definition of done) live in
[AGENTS.md](AGENTS.md), which is the canonical source for agent and
contributor behavior; security reporting lives in [SECURITY.md](SECURITY.md).

The defining architectural constraint: **Postgres is the only
infrastructure dependency.** No Kafka, no RabbitMQ, no Redis. Postgres is
the source of truth *and* the queue — deliveries are claimed with
`FOR UPDATE SKIP LOCKED`, which turns one database into a horizontally
scalable, transactional work queue. Fewer moving parts, one backup story,
and the fan-out is atomic with the event ingest.

## 1. System overview

```text
  Producer SaaS app
        │  POST /v1/events   (tenant API key + Idempotency-Key header)
        ▼
┌─────────────────────────────────────────────────────────────────┐
│  Control plane (Go net/http, stdlib router)                     │
│   • endpoint CRUD + secret rotation (AES-256-GCM envelope)      │
│   • idempotent event ingest (per-tenant idempotency key)        │
│   • transactional fan-out: 1 event → N deliveries               │
│   • attempt logs, DLQ browsing, replay jobs (cursor-paginated)  │
└──────────────────────────────┬──────────────────────────────────┘
                               │  single ACID transaction
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│  Postgres 16 — source of truth and queue                        │
│   tenants · endpoints · events · deliveries · delivery_attempts │
│   queue state lives in partial indexes on deliveries.status     │
└──────────────────────────────┬──────────────────────────────────┘
                               │  FOR UPDATE SKIP LOCKED (fair claim)
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│  Worker pool — N horizontally scaled replicas of one binary     │
│   fair batch claimer (per-endpoint cap, skips open circuits)    │
│   lease reaper (recovers crashed workers' rows)                 │
│   Standard Webhooks signer (dual-secret rotation window)        │
│   hardened HTTP sender (SSRF-safe dialer, timeouts, caps)       │
│   retry backoff + distributed circuit breaker                   │
│   Prometheus metrics + structured JSON logs + graceful drain    │
└──────────────────────────────┬──────────────────────────────────┘
                               │  HTTPS POST (webhook-id / -timestamp / -signature)
                               ▼
                    Customer webhook endpoints
```

**Runtime model.** One binary, three modes (`--mode api|worker|all`, or
`RELAYD_MODE`): API replicas serve the control plane, worker replicas run
the delivery loop, and either can be scaled independently (or combined with
`all` for single-container local runs). Migrations apply at startup,
serialized across replicas by a Postgres session-level advisory lock, so
rolling restarts are safe. Shutdown drains in-flight deliveries before
exiting. `/healthz` is liveness; `/readyz` reports real dependency health
(pool ping).

**Delivery state machine.**

```text
 pending ──claim (+lease)──► processing ──2xx──► delivered
    ▲                           │
    │        retryable failures │  5xx, 408, 429, timeouts, conn errors
    │        (backoff + jitter) │  → next_attempt_at = now() + backoff
    └───────────────────────────┤
                                │  terminal failures (other 4xx/3xx)
                                │  or attempt_count ≥ max_attempts
                                ▼
                           dead_letter ──replay job──► pending

 processing rows whose lease_until has passed are reclaimed by the reaper
 (→ pending, or → dead_letter once attempts are exhausted): a worker can be
 kill -9'd mid-flight and its deliveries recover without operator help.
```

## 2. Tech stack & dependencies

Versions below are exact, taken from `go.mod`; anything not listed is either
stdlib or indirect. The dependency set grows only through verified additions
(see the supply-chain rule below).

| Layer | Choice | Version | License / notes |
| --- | --- | --- | --- |
| Language | Go | 1.27.5 (`go.mod` pin, `GOTOOLCHAIN=auto`) | stdlib-first: `net/http`, `log/slog`, `crypto/*`, `context` |
| Postgres driver | `github.com/jackc/pgx/v5` (`pgxpool`) | v5.14.0 | MIT |
| Migrations | `github.com/pressly/goose/v3` | v3.30.2 | MIT; embedded SQL, session advisory lock |
| Database | PostgreSQL | 16 (`postgres:16-alpine`) | `gen_random_uuid()` is built in — no extensions |
| Lint | `golangci-lint` (via `go.mod` `tool` directive) | v2.16.0 | GPL-3.0 — **dev-only**, executed via `go tool`, never linked into the binary |
| Vuln audit | `govulncheck` (`golang.org/x/vuln`, `tool` directive) | v1.11.0 | dev-only tool |
| CI | GitHub Actions | — | actions pinned to full SHAs; least-privilege `permissions`; see `.github/workflows/ci.yml` |
| Local dev | Docker Compose + Makefile | — | Postgres 16 service; `make` targets are thin wrappers over `go` commands |

Planned additions (land with their steps, each passing the verification rule
first): `prometheus/client_golang` (metrics) and `k6` (load testing, not a
Go dependency).

**Supply-chain rule (hard requirement).** No dependency is added without
verifying: it exists on the official registry, has a legitimate maintainer
history, and carries an MIT-compatible license (the repo is MIT). Runtime
dependencies must be MIT/Apache-compatible; dev tools may differ (golangci-lint
is GPL-3.0) but are executed, never linked. Every addition is recorded in its
PR description. `go mod verify` and `govulncheck` run in CI on every push.

## 3. Repository layout

Directories appear as the steps that need them land; the canonical layout is:

```text
cmd/
  relayd/              single binary: --mode api|worker|all, graceful shutdown
  mock-receiver/       built-in test webhook receiver (load/chaos testing)
internal/
  api/                 control plane: routing, handlers, auth middleware
  config/              environment config loading, fail-fast validation
  store/               pgxpool, migration runner, ALL queue SQL
                       (events fan-out, claims, state transitions)
  crypto/              AES-256-GCM secret envelope + Standard Webhooks signer
  sender/              hardened HTTP client: SSRF dial-time defense,
                       timeouts, response caps, retry classification
  worker/              worker pool, fair claimer, lease reaper, backoff,
                       circuit breaker
  clock/               time seam (injectable clock for lease/deadline logic)
pkg/
  webhookverify/       PUBLIC library: verify Standard Webhooks signatures
migrations/            embedded goose SQL (append-only log)
loadtest/              k6 scenarios
docs/adr/              architecture decision records
.githooks/             commit-msg format check; fail-closed pre-commit secret scan
.github/workflows/     CI: build, race tests, lint, vuln audit, integration
                       tests against Postgres, gitleaks, actionlint
```

**Visibility rule:** `internal/` must never be imported from `pkg/` (Go
visibility). `pkg/` is the public surface — code external consumers may
depend on (the signature verifier); everything else is private.

## 4. Coding conventions

**Style & tooling**

- `gofmt` formatting enforced via golangci-lint; the standard set plus
  `bodyclose` and `gosec` is enabled; `exhaustive` lands with the first
  enum-typed domain. Policy: **zero issues** — `make lint` must be clean.
- Comments explain *why*, not *what*; exported symbols carry godoc.
- Dev tools run via `go tool` (pinned in `go.mod`), so versions are
  reproducible with no separate installs.

**Errors & startup**

- Errors on meaningful paths are handled or wrapped with context (`%w`);
  never swallowed (`_ = err` is a bug in this codebase — silent failure in a
  delivery system loses webhooks).
- Fail fast at startup: invalid config or an unreachable database aborts the
  process before it can serve; no lazy degradation of critical dependencies.

**I/O & concurrency**

- Every I/O boundary carries a `context.Context` and an explicit timeout
  (server: `ReadHeaderTimeout`, `WriteTimeout`, `IdleTimeout`; sends:
  per-delivery deadline; dial: connect/keep-alive limits).
- Goroutines are bounded (semaphore-backed worker pool); unbounded spawns are
  not a pattern here. The race detector runs in CI (`-race`); code must be
  race-free, and time-dependent logic (leases, backoff, circuit windows) goes
  through the `internal/clock` seam so it is testable.

**SQL**

- All queue-state transitions happen **only** via SQL in `internal/store` —
  no ad-hoc `UPDATE`s elsewhere. Parameterized queries only.
- List endpoints use keyset (cursor) pagination on `(created_at, id)`, never
  `OFFSET`.

**Security posture in code**

- Plaintext signing secrets and event payloads are never logged; secrets at
  rest go through the `internal/crypto` envelope; comparisons of secrets and
  signatures are constant-time (`hmac.Equal`).
- Prometheus metric labels stay low-cardinality: no `tenant_id`,
  `endpoint_id`, or per-event labels.
- Structured JSON logs via `log/slog`.

**Testing**

- Table-driven tests; `httptest` for HTTP surfaces; a real Postgres for
  anything about locking, claims, or constraints (the `integration` build
  tag keeps it out of unit runs).
- The integration suite **fails loudly** when no DSN is configured — there are
  no skipped suites. Tests reset via drop + re-migrate, so they are
  order-independent and `-shuffle`-safe.
- Weakening a check to make CI green is prohibited (no `//nolint`, no
  `t.Skip`, no relaxed thresholds, no deleted assertions). Fix the root
  cause; a failing check is the system working.

Git/PR workflow, branch naming, and the verification definition of done are
specified in [AGENTS.md](AGENTS.md) and are not restated here.

## 5. Database schema

Source of truth: `migrations/00001_init_schema.sql` (embedded, applied at
startup). Summary below; constraints listed are the ones that encode design
decisions.

### tenants

| Column | Definition |
| --- | --- |
| `id` | `uuid` PK, default `gen_random_uuid()` |
| `name` | `text NOT NULL`, non-empty CHECK |
| `api_key_hash` | `text NOT NULL UNIQUE`, CHECK `^[0-9a-f]{64}$` — SHA-256 hex of the tenant API key; **plaintext keys are never stored** |
| `created_at` | `timestamptz NOT NULL DEFAULT now()` |

### endpoints

Webhook targets owned by a tenant. Soft-deleted (`deleted_at`) so in-flight
deliveries keep a valid FK target; no cascade from tenants.

| Column | Definition |
| --- | --- |
| `id`, `tenant_id` | `uuid` PK / FK → tenants |
| `url` | `text NOT NULL`, CHECK http(s) scheme and ≤ 2048 bytes |
| `secret_enc` | `bytea NOT NULL` — AES-256-GCM envelope of the signing secret; AAD binds it to this endpoint's id |
| `prev_secret_enc`, `prev_secret_expires_at` | dual-secret rotation window; while the expiry is in the future, senders emit both signatures |
| `event_types` | `text[] NOT NULL DEFAULT '{}'` — subscription filter; **empty array = all event types** |
| `max_concurrency` | `integer NOT NULL DEFAULT 5`, CHECK ≥ 1 — fair-claim cap for in-flight deliveries |
| `enabled` | `boolean NOT NULL DEFAULT true` |
| `circuit_state` | `text NOT NULL DEFAULT 'closed'`, CHECK `closed|open|half_open` |
| `circuit_open_until` | `timestamptz` — bounds the open window (NULL unless `open`) |
| `half_open_until` | `timestamptz` — time-bounded lease for the half-open probe (NULL unless `half_open`); a lease cannot wedge the way an in-flight flag would if a worker dies |
| `consecutive_failures` | `integer NOT NULL DEFAULT 0`, CHECK ≥ 0 |
| `created_at`, `deleted_at` | `timestamptz`; `deleted_at` is the soft delete |

Index: `endpoints_tenant_idx (tenant_id, created_at) WHERE deleted_at IS NULL`
— the common control-plane listing.

### events

Ingested payloads. Idempotency is per tenant.

| Column | Definition |
| --- | --- |
| `id`, `tenant_id` | `uuid` PK / FK → tenants |
| `event_type` | `text NOT NULL`, non-empty CHECK |
| `payload` | `jsonb NOT NULL` — the 256 KiB body cap is enforced at the API layer (`http.MaxBytesReader`), not in the database |
| `payload_hash` | `text NOT NULL`, CHECK `^[0-9a-f]{64}$` — SHA-256 hex of the raw request body at ingest; replaying a key with a different hash is a 409 conflict |
| `idempotency_key` | `text NOT NULL`, non-empty CHECK |
| `created_at` | `timestamptz NOT NULL DEFAULT now()` |
| — | `UNIQUE (tenant_id, idempotency_key)` — the idempotency backstop (also covers the tenant FK) |

### deliveries

The queue. One row per (event, endpoint), claimed by workers with
`FOR UPDATE SKIP LOCKED`.

| Column | Definition |
| --- | --- |
| `id`, `tenant_id`, `event_id`, `endpoint_id` | `uuid`; FKs to tenants/events/endpoints |
| `webhook_id` | `text NOT NULL UNIQUE` — **stable per delivery, not per attempt**; emitted as the Standard Webhooks `webhook-id` so receivers can dedupe retries |
| `status` | `text NOT NULL DEFAULT 'pending'`, CHECK `pending|processing|delivered|dead_letter` |
| `attempt_count` | `integer NOT NULL DEFAULT 0`, CHECK ≥ 0 — incremented on claim |
| `max_attempts` | `integer NOT NULL DEFAULT 8`, CHECK ≥ 1 |
| `next_attempt_at` | `timestamptz NOT NULL DEFAULT now()` — when the row becomes claimable (backoff lands here) |
| `locked_by`, `lease_until` | claiming worker identity and lease expiry; the reaper reclaims rows whose lease has passed |
| `is_retry` | `boolean NOT NULL DEFAULT false` — fair claiming prefers fresh work over retry backlogs |
| `last_http_status` | `integer`, CHECK 100–599, NULL until a response exists — telemetry |
| `created_at`, `delivered_at` | `timestamptz` |
| — | `UNIQUE (event_id, endpoint_id)` — at most one delivery per event per endpoint |

### delivery_attempts

Immutable audit log of every send attempt — append-only, one row per attempt.

| Column | Definition |
| --- | --- |
| `id`, `delivery_id` | `uuid` PK / FK → deliveries |
| `attempt_num` | `integer NOT NULL`, CHECK ≥ 1 |
| `http_status` | `integer`, CHECK 100–599, NULL when the attempt failed before a response existed |
| `error_code`, `response_snippet` | `text NOT NULL DEFAULT ''` — failure classification and a bounded response excerpt |
| `latency_ms` | `integer`, CHECK ≥ 0 |
| `attempted_at` | `timestamptz NOT NULL DEFAULT now()` |
| — | `UNIQUE (delivery_id, attempt_num)` — also serves as the FK index |

### Queue indexes (deliveries)

The claim/reaper/DLQ queries read these partial indexes; keeping them partial
is what keeps claiming fast with millions of `delivered` rows. The `event_id`
FK needs no separate index — it is the leading column of
`UNIQUE (event_id, endpoint_id)`.

| Index | Definition | Supports |
| --- | --- | --- |
| `idx_deliveries_pending` | `(next_attempt_at, endpoint_id) WHERE status = 'pending'` | fair batch claim (SKIP LOCKED scan) |
| `idx_deliveries_processing_lease` | `(lease_until) WHERE status = 'processing'` | lease reaper scan |
| `idx_deliveries_endpoint_inflight` | `(endpoint_id) WHERE status = 'processing'` | per-endpoint in-flight counting for the claim cap |
| `idx_deliveries_dlq` | `(tenant_id, endpoint_id, created_at DESC) WHERE status = 'dead_letter'` | DLQ browsing / replay jobs |
| `deliveries_tenant_idx` | `(tenant_id)` | tenant FK; per-tenant delivery queries |
| `deliveries_endpoint_idx` | `(endpoint_id)` | endpoint FK; per-endpoint delivery queries |

### Migration policy

- Migrations are an **append-only log**: never edit a shipped migration; add
  a new numbered one (`00002_…`, …). `replay_jobs` arrives as `00002` with
  the DLQ/replay step.
- Applied at startup by the binary (embedded FS) and serialized across
  replicas with a Postgres session-level advisory lock; the lock releases
  automatically if a holder crashes.
- The goose CLI can apply the same files from disk for operators who prefer
  decoupled migration deploys.

## 6. Core invariants

These properties the system must maintain; violations are bugs, not
trade-offs.

1. **At-least-once delivery.** Not exactly-once — receivers must dedupe via
   the stable `webhook_id` (`webhook-id` header). Duplicates are possible
   (a delivery may be re-sent after a crash between send and state commit);
   loss is not.
2. **Queue state machine.** `pending → processing → delivered | dead_letter`;
   retryable failures return rows to `pending` with a backoff; expired leases
   reclaim to `pending` (or `dead_letter` when attempts are exhausted);
   replay jobs re-queue `dead_letter` rows. Transitions happen only via SQL
   in `internal/store`.
3. **One delivery per (event, endpoint).** `UNIQUE (event_id, endpoint_id)`;
   fan-out into an existing pair is a no-op, never a duplicate.
4. **Idempotent ingest.** `UNIQUE (tenant_id, idempotency_key)`; same key +
   same `payload_hash` returns the original event, same key + different hash
   is a conflict (409). N concurrent retries of one ingest create exactly one
   event row.
5. **Transactional fan-out.** The event row and its deliveries are created in
   a single Postgres transaction — no partial fan-out, no fan-out without an
   event, no duplicate fan-out on ingest retry.
6. **Every `processing` row carries a lease.** `locked_by` + `lease_until`;
   the reaper reclaims expired leases, so a crashed worker cannot strand
   deliveries.
7. **Bounded retries.** `attempt_count` increments on claim;
   `attempt_count >= max_attempts` dead-letters instead of retrying forever.
8. **Append-only audit.** `delivery_attempts` is never updated or deleted;
   `UNIQUE (delivery_id, attempt_num)` guarantees one row per attempt.
9. **Secrets are never plaintext.** Signing secrets at rest are AES-256-GCM
   envelopes bound (via AAD) to their endpoint's id; tenant API keys at rest
   are SHA-256 hashes. Neither appears in logs.
10. **Circuit state is shared, not in-process.** Per-endpoint circuit state
    lives in Postgres so all worker replicas agree; probe windows are
    time-bounded leases (`half_open_until`), so a dead worker cannot wedge an
    endpoint mid-probe.
11. **`webhook_id` is stable per delivery** and equals the `webhook-id`
    header receivers see on every attempt of that delivery.
12. **Migrations are append-only** once on `main`.
13. **Metric labels are low-cardinality.** No `tenant_id`, `endpoint_id`, or
    per-event labels — ever.
14. **Empty `event_types` means "all types".** The fan-out matches
    `$2 = ANY(event_types) OR cardinality(event_types) = 0`.
15. **Endpoints are soft-deleted.** `deleted_at` keeps FK targets valid for
    in-flight deliveries; there are no cascades.

## 7. Do-not-touch rules

Codebase-level prohibitions. The process-level ones (no committing to `main`,
no `--no-verify`, no force-push, no secrets in history, no weakening checks)
are in [AGENTS.md](AGENTS.md).

- **`migrations/*.sql` on `main`** — never edit a shipped migration; add a
  new numbered one. They are an append-only record.
- **Queue-state columns** (`deliveries.status`, `attempt_count`,
  `next_attempt_at`, `locked_by`, `lease_until`, `delivered_at`;
  `endpoints.circuit_state`, `consecutive_failures`, `circuit_open_until`,
  `half_open_until`) — written only by `internal/store` SQL. No ad-hoc
  updates from handlers or workers.
- **Webhook header formats** — Standard Webhooks spec only (`webhook-id`,
  `webhook-timestamp`, `webhook-signature`; `v1,<base64(HMAC)>` tokens).
  Never invent a header, scheme, or signature format.
- **SSRF defenses** — the dial-time `net.Dialer.Control` checks (loopback,
  private, link-local, multicast, unspecified, IPv4-mapped IPv6) and the
  no-environment-proxies rule are security boundaries, not tunables. The
  `ALLOW_PRIVATE_IPS` / `RELAYD_ALLOW_HTTP_ENDPOINTS` dev flags exist for
  local testing only and must remain false in any reachable deployment.
- **Secret & payload logging** — plaintext signing secrets and event payloads
  never enter logs, errors, or metrics labels.
- **The unique constraints** (`UNIQUE(event_id, endpoint_id)`,
  `UNIQUE(delivery_id, attempt_num)`, `UNIQUE(tenant_id, idempotency_key)`,
  `UNIQUE(webhook_id)`) — they back the delivery, audit, and idempotency
  invariants; dropping one silently changes semantics.
- **Partial index predicates** — the queue queries read exactly
  `idx_deliveries_pending`, `idx_deliveries_processing_lease`,
  `idx_deliveries_endpoint_inflight`, `idx_deliveries_dlq`; changing a
  predicate or name without the corresponding query changes breaks claiming.
- **`internal/` ← `pkg/` imports** — the public library (`pkg/webhookverify`)
  must not depend on private app code.
- **`go.mod` `tool` directive** — dev tools are executed via `go tool`, never
  imported or linked into the binary (golangci-lint is GPL-3.0; the shipped
  binary is MIT).
- **`.githooks/`** — fail-closed by design; never bypass with `--no-verify`.

# AGENTS.md

Canonical guidance for AI coding agents and humans working in this repository.
This file is the single source of truth for agent behavior; tool-specific
configs (`.claude/`, `.cursor/`, `.mcp.json`, etc.) must defer to it and may
only add tool mechanics — never divergent rules.

## What this repository is

`relayd` — a multi-tenant webhook delivery & replay engine in Go + Postgres.
This is a **public** repository: everything committed is permanent and
public. Never commit secrets, tokens, private URLs, or local machine paths.

## Current state (read before acting)

The Go module (`github.com/dhjohan/relayd`, Go 1.27.5 pinned in `go.mod`)
provides the `relayd` server (`--mode api|worker|all`, JSON `slog` logging,
graceful shutdown, `/healthz` + `/readyz`) and `relayd admin create-tenant`
for one-time tenant API-key provisioning. Server modes require both
`RELAYD_DATABASE_URL` and `RELAYD_MASTER_KEY` at startup. The **database
layer** applies embedded goose migrations at startup (serialized across
replicas with a Postgres session advisory lock), owns a `pgxpool` connection
pool, and backs `/readyz` with a pool ping. `internal/store` holds tenant,
endpoint, and idempotent event-ingest persistence; `internal/crypto`
provides the AES-256-GCM envelope bound to the endpoint UUID and the
Standard Webhooks `v1` signer; `pkg/webhookverify` is the public verifier.
The **control-plane API** (`internal/api`) exposes Bearer-authenticated
`/v1/endpoints` CRUD, endpoint secret rotation with a grace window, and
`POST /v1/events` with per-tenant idempotency. Plaintext endpoint secrets are
returned exactly once on create/rotate and never read back. Event ingest is a
**transactional outbox**: a new event row and its fan-out into one delivery
per subscribed endpoint (empty `event_types` = all types; disabled and
soft-deleted endpoints are skipped) commit together, and idempotent replays
create no duplicate deliveries. Read APIs (`GET /v1/events`,
`GET /v1/events/{id}`, `GET /v1/events/{id}/deliveries`,
`GET /v1/deliveries`, `GET /v1/deliveries/{id}/attempts`) are tenant-scoped
with keyset pagination on `(created_at DESC, id DESC)` — never OFFSET. The
event detail includes the payload, which must never be logged. The
**hardened sender** (`internal/sender`) is the outbound delivery client: it
validates every resolved address at dial time via `net.Dialer.Control`
(defeating DNS rebinding; private/loopback/link-local/multicast/unspecified
rejected unless `AllowPrivateIPs`), never follows redirects, ignores
environment proxies, and caps response-body reads. The **fair `SKIP LOCKED`
claim** (`ClaimStore` in `internal/store/claim.go`) atomically takes batches
of due deliveries in a single statement: per-endpoint ranking (`is_retry ASC`,
then `next_attempt_at ASC`), per-endpoint concurrency caps
(`max_concurrency - in-flight`), round-robin batch pick, `FOR UPDATE SKIP
LOCKED` lock, and a `processing` flip with a 30-second lease and the worker
identity. Eligibility gates on `enabled`, soft-delete, and circuit state
(`closed`, or `open` past `circuit_open_until`, or `half_open` with a
missing/expired probe lease); exhausted deliveries
(`attempt_count >= max_attempts`) are never claimed. The **worker pool**
(`internal/worker`) claims batches and delivers them: per delivery it fetches
the payload, decrypts secrets (AAD = canonical endpoint UUID), signs Standard
Webhooks headers, sends, and records the attempt; outcomes go through
`OutcomeStore` (`Complete` → delivered; `Reschedule` → pending with a fixed
delay or `dead_letter` when exhausted; `Release` → unstarted rows back to
pending on graceful shutdown), all lease-guarded with `ErrLeaseLost` so a
stalled worker cannot clobber the new owner. The **lease reaper** reclaims
expired leases (crash recovery; at-least-once). `--mode worker|all` runs the
pool (`RELAYD_WORKER_CONCURRENCY`, `RELAYD_WORKER_POLL_INTERVAL`,
`RELAYD_SHUTDOWN_TIMEOUT`, `RELAYD_ALLOW_PRIVATE_IPS`). Integration runs use
`-p 1`: every integration package resets the one shared schema, so test
binaries must not run concurrently. **Not yet landed:** retry/backoff
scheduling (full jitter + `Retry-After`; failures currently use a fixed
delay), circuit-breaker transitions, DLQ replay, metrics, and the k6
loadtest. Verify the current tree before assuming anything.

## Repository checks (runnable today)

| Purpose                        | Command                                   |
| ------------------------------ | ----------------------------------------- |
| Install git hooks (once/clone) | `git config core.hooksPath .githooks`     |
| Secret scan, staged diff       | `gitleaks git --staged .`                 |
| Secret scan, full history      | `gitleaks git .`                          |
| Whitespace / conflict markers  | `git diff --cached --check`               |
| Workflow lint                  | `actionlint` (CI job `workflows`)         |

`.githooks/pre-commit` fails closed: it blocks the commit when no secret
scanner (gitleaks binary, repo-local `.tools/gitleaks`, or Docker) is
available. Install it with the command above; never use `--no-verify`.

## Commands (canonical)

Run the `go` commands directly if `make` is unavailable — the Makefile is a
thin wrapper, not the contract. Dev tools are pinned in `go.mod` via the
`tool` directive and invoked with `go tool`, so their versions are
reproducible with no separate installs.

- Build: `go build ./cmd/relayd` (or `make build` → `bin/relayd`)
- Lint: `go tool golangci-lint run ./...` (or `make lint`)
- Vet: `go vet ./...` (or `make vet`)
- Unit tests: `go test -race ./...` (or `make test`)
- Integration tests: `make test-integration` →
  `go test -race -tags=integration ./...` against a real Postgres. Requires
  `RELAYD_DATABASE_URL` (start one with `docker compose up -d`). The suite is
  behind the `integration` build tag, so unit runs never touch it.
- Vulnerability audit: `go tool govulncheck ./...` (or `make audit`)
- Everything (unit): `make verify`

Windows: the race detector needs cgo, i.e. `CGO_ENABLED=1` and a C compiler
(MinGW-w64 gcc, e.g. via WinLibs); Linux CI ships one. Integration tests run
in CI against a `services: postgres` job; locally they need Docker Desktop
(or any Postgres) plus the DSN exported.

Do not guess flags or library APIs: verify versions against `go.mod` /
`go.sum` and official docs before writing code.

## Architecture & boundaries

- Layout (directories appear as the steps that need them land): `cmd/`
  (binaries), `internal/` (private app code), `pkg/` (public library),
  `migrations/` (SQL), `loadtest/` (k6), `docs/adr/`.
- `internal/` must never be imported from `pkg/` (Go visibility rule).
- Dev tools declared via the `tool` directive are executed, never linked
  into the binary (e.g. golangci-lint is GPL-3.0). Runtime dependencies
  must be MIT/Apache-compatible with the repo's MIT license — verify each
  before adding.
- `migrations/*.sql` are an append-only log: never edit a shipped
  migration; add a new numbered one.
- Queue state transitions (`pending/processing/delivered/dead_letter`,
  circuit states) happen only via SQL in `internal/store`; no ad-hoc
  UPDATEs elsewhere.
- Secrets at rest go through `internal/crypto` (AES-256-GCM envelope).
  Plaintext signing secrets and event payloads must never be logged.
- Webhook signatures follow the Standard Webhooks spec; never invent
  header formats or schemes. `webhook-id` is stable per delivery (not per
  attempt) so receivers can dedupe retries.
- SSRF defenses live at dial time (`net.Dialer.Control`), never only at
  URL-registration time; the sender must not use environment proxies.
- Prometheus metrics labels must stay low-cardinality: no `tenant_id`,
  `endpoint_id`, or per-event labels.

## Hard prohibitions

- Don't weaken a check to make CI green (no `//nolint`, `t.Skip`, relaxed
  thresholds, deleted assertions). Instead fix the root cause. Because a
  failing check is the system working.
- Don't commit `.env*`, keys, or tokens. Instead use `.env.example`
  placeholders. Because this repo is public and history is permanent.
- Don't hand-edit shipped migrations or generated files. Instead add new
  ones. Because they are append-only records.
- Don't bypass git safety: no `--no-verify`, no force-push to shared
  branches, no amending pushed commits, no direct commits to `main`.
  Instead open a branch + PR. Because review and CI are the quality gate.
- Don't add a dependency without verifying it exists on the official
  registry, has a legitimate maintainer history, and is MIT-compatible.
  Because supply-chain trust is verified manually here.
- Don't swallow errors (`_ = err` on meaningful paths). Instead handle or
  wrap with context. Because silent failure in a delivery system loses
  webhooks.

## Git & PR rules

- Never commit to `main`. One branch per logical task:
  `feat/…`, `fix/…`, `chore/…`, `sec/…`, `ci/…`, `docs/…`, `test/…`.
- Atomic Conventional Commits (`feat:`, `fix:`, `chore:`, `ci:`, `docs:`,
  `sec:`, `test:`, `refactor:`); the `commit-msg` hook enforces the format.
- Inspect before staging: `git status`, then `git diff`. Never `git add -A`
  blindly; untracked scratch files must not sneak in.
- One implementation-plan step per branch/PR; open PRs as draft until the
  author marks them ready.

## Definition of done

A change is done only when all of the following pass on the branch, with
raw output pasted into the PR (never self-certify):

1. Repository checks above: secret scan clean, hooks pass.
2. `actionlint` clean on `.github/workflows`.
3. `make verify` (build, lint, vet, race tests, vuln audit) all green.
4. Any new dependency passes the verification rule above and is recorded
   in the PR description.

If a check fails, fix the code — never the check.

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

The Go module has **not** been bootstrapped yet: there is no `go.mod`, no
`Makefile`, and no application code. The first feature PR adds them. Until
then, only the *Repository checks* below are runnable. The PR that adds
tooling must update this file in the same change.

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

## Commands (live once the Go toolchain lands)

- Build: `make build`
- Lint + vet: `make lint` (golangci-lint) and `go vet ./...`
- Unit tests: `make test` → `go test -race ./...`
- Integration tests: `make test-integration` (needs Docker Compose Postgres)
- Dependency audit: `make audit` → `govulncheck ./...`
- Everything: `make verify`

Do not guess flags or library APIs: verify versions against `go.mod` /
`go.sum` and official docs before writing code.

## Architecture & boundaries

- Layout: `cmd/` (binaries), `internal/` (private app code), `pkg/`
  (public library), `migrations/` (SQL), `loadtest/` (k6), `docs/adr/`.
- `internal/` must never be imported from `pkg/` (Go visibility rule).
- `migrations/*.sql` are an append-only log: never edit a shipped
  migration; add a new numbered one.
- Queue state transitions (`pending/processing/delivered/dead_letter`,
  circuit states) happen only via SQL in `internal/store`; no ad-hoc
  UPDATEs elsewhere.
- Secrets at rest go through `internal/crypto` (AES-256-GCM envelope).
  Plaintext signing secrets and event payloads must never be logged.
- Webhook signatures follow the Standard Webhooks spec; never invent
  header formats or signature schemes.
- SSRF defenses live at dial time (`net.Dialer.Control`), never only at
  URL-registration time.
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
3. Post-bootstrap: `make lint`, `go vet ./...`, and `go test -race ./...`
   all green.
4. Any new dependency passes the verification rule above and is recorded
   in the PR description.

If a check fails, fix the code — never the check.

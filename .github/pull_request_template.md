## What & why

<!-- One paragraph: what this PR changes and why. Reference the plan step or issue. -->

## Change type

<!-- Commit title must be a Conventional Commit, e.g. "feat: ..." / "sec: ..." -->

## Verification

<!-- Paste raw command output below or link the CI run. Never self-certify. -->

- [ ] Secret scan clean (`gitleaks git .` locally, or CI `secret-scan` green)
- [ ] Workflows lint clean (`actionlint` locally, or CI `workflows` green)
- [ ] `go test -race ./...` green (once the Go module exists)
- [ ] `make lint` / `make verify` clean (once the Makefile exists)
- [ ] No new dependencies, or each one verified: exists on the official
      registry, legitimate maintainer history, MIT-compatible license

## Guardrails

- [ ] No secrets, tokens, `.env*` files, or local absolute paths in the diff
- [ ] Branch is not `main`; commits are atomic Conventional Commits
- [ ] No checks weakened or bypassed (`--no-verify`, skipped tests, relaxed
      thresholds) to force green

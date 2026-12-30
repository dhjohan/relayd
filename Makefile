# relayd development tasks.
#
# The `go` commands below are the canonical contract (see AGENTS.md); this
# Makefile is a thin, portable wrapper so `make verify` works for everyone.
# Dev tools (golangci-lint, govulncheck) are pinned in go.mod via the `tool`
# directive and invoked with `go tool`, so their versions travel with the repo.
#
# Requires: the Go toolchain named in go.mod (GOTOOLCHAIN=auto fetches it;
# the `tool` directive itself needs Go 1.24+). A C compiler is required only
# for the race detector (`go test -race`); Linux CI ships one, Windows needs
# MinGW-w64.

GO ?= go
BIN := bin

.PHONY: all build hooks lint vet test test-integration audit verify

all: verify

## build: compile the relayd binary into bin/
build:
	$(GO) build -o $(BIN)/relayd ./cmd/relayd

## hooks: point git at the repo-managed hooks (run once per clone)
hooks:
	git config core.hooksPath .githooks

## lint: static analysis via golangci-lint (version pinned in go.mod)
lint:
	$(GO) tool golangci-lint run ./...

## vet: go vet
vet:
	$(GO) vet ./...

## test: unit tests with the race detector (needs CGO_ENABLED=1 + a C compiler)
test:
	$(GO) test -race ./...

## test-integration: integration tests against a real Postgres. Requires
## RELAYD_DATABASE_URL (start one with `docker compose up -d`). The suite is
## behind the `integration` build tag, so `make test` never touches it.
## Packages run serially (-p 1): every integration package resets the one
## shared schema, so concurrent test binaries would trample each other.
test-integration:
	$(GO) test -race -tags=integration -count=1 -p 1 ./...

## audit: reachable-dependency vulnerability scan (govulncheck)
audit:
	$(GO) tool govulncheck ./...

## verify: everything a PR must pass before review
verify: build lint vet test audit

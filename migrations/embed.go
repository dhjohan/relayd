// Package migrations embeds the SQL migration log.
//
// Migrations are an append-only record (AGENTS.md): never edit a shipped
// migration; add a new numbered one (00002_…, 00003_…). The embedded FS is
// what the running binary applies at startup via internal/store.Migrate;
// the goose CLI can apply the same files from disk for operators who prefer
// decoupled migration deploys.
package migrations

import "embed"

// FS holds migrations/*.sql, rooted at this package directory.
//
//go:embed *.sql
var FS embed.FS

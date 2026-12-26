package store_test

import (
	"context"
	"io/fs"
	"path"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dhjohan/relayd/internal/store"
	"github.com/dhjohan/relayd/migrations"
)

func TestOpenRejectsInvalidDSN(t *testing.T) {
	_, err := store.Open(context.Background(), "://not-a-dsn", 4)
	if err == nil {
		t.Fatal("Open() with malformed DSN: expected error, got nil")
	}
	if !strings.Contains(err.Error(), "parse database url") {
		t.Errorf("error %q should mention the parse failure", err)
	}
}

func TestOpenFailsOnUnreachableDatabase(t *testing.T) {
	// Nothing listens on port 1; the ping must fail fast rather than hang.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Credential-free DSN on purpose: this exercises the ping-failure path,
	// and hardcoded credentials in source are a gosec finding (G101).
	_, err := store.Open(ctx, "postgres://localhost:1/relayd?sslmode=disable", 4)
	if err == nil {
		t.Fatal("Open() against an unreachable database: expected error, got nil")
	}
	if !strings.Contains(err.Error(), "ping database") {
		t.Errorf("error %q should mention the ping failure", err)
	}
}

func TestMigrationsValidate(t *testing.T) {
	// Structural check of the embedded migration log without a database, so
	// `make verify` catches the common authoring mistakes even where no
	// Postgres is available. (The integration suite applies them for real.)
	//
	// We assert the invariants goose itself relies on: a numeric version
	// prefix, exactly one "-- +goose Up" annotation per file, and no
	// duplicate versions.
	versionRe := regexp.MustCompile(`^(\d+)_.*\.sql$`)

	entries, err := fs.ReadDir(migrations.FS, ".")
	if err != nil {
		t.Fatalf("reading embedded migrations: %v", err)
	}

	seen := map[int64]string{}
	count := 0
	for _, e := range entries {
		if e.IsDir() || path.Ext(e.Name()) != ".sql" {
			continue
		}
		count++
		m := versionRe.FindStringSubmatch(e.Name())
		if m == nil {
			t.Errorf("migration %q: want a numeric version prefix like 00001_name.sql", e.Name())
			continue
		}
		version, err := strconv.ParseInt(m[1], 10, 64)
		if err != nil {
			t.Errorf("migration %q: bad version %q: %v", e.Name(), m[1], err)
			continue
		}
		if prev, ok := seen[version]; ok {
			t.Errorf("migration %q: duplicate version %d (already used by %q)", e.Name(), version, prev)
		}
		seen[version] = e.Name()

		body, err := fs.ReadFile(migrations.FS, e.Name())
		if err != nil {
			t.Errorf("migration %q: unreadable: %v", e.Name(), err)
			continue
		}
		if strings.Count(string(body), "-- +goose Up") != 1 {
			t.Errorf("migration %q: want exactly one '-- +goose Up' annotation", e.Name())
		}
		upIdx := strings.Index(string(body), "-- +goose Up")
		downIdx := strings.Index(string(body), "-- +goose Down")
		if downIdx != -1 && upIdx > downIdx {
			t.Errorf("migration %q: '-- +goose Up' must come before '-- +goose Down'", e.Name())
		}
	}

	if count == 0 {
		t.Fatal("no embedded migrations found")
	}
}

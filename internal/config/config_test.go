package config_test

import (
	"encoding/base64"
	"os"
	"strings"
	"testing"

	"github.com/dhjohan/relayd/internal/config"
)

// envKeys are the environment variables Load reads. Every test starts from a
// hermetic baseline by unsetting all of them, then sets only what it needs.
var envKeys = []string{
	"RELAYD_MODE",
	"RELAYD_LOG_LEVEL",
	"RELAYD_HTTP_ADDR",
	"RELAYD_DATABASE_URL",
	"RELAYD_DB_MAX_CONNS",
	"RELAYD_MASTER_KEY",
}

// unsetEnv removes the given variables for the duration of the test and
// restores any that previously existed. t.Setenv cannot unset, so this helper
// exists to simulate a truly-absent variable.
func unsetEnv(t *testing.T, keys ...string) {
	t.Helper()
	for _, key := range keys {
		if old, ok := os.LookupEnv(key); ok {
			t.Cleanup(func() { _ = os.Setenv(key, old) })
		}
		_ = os.Unsetenv(key)
	}
}

func TestLoadDefaults(t *testing.T) {
	unsetEnv(t, envKeys...)

	cfg, err := config.Load("")
	if err != nil {
		t.Fatalf("Load() with defaults: unexpected error: %v", err)
	}
	if cfg.Mode != config.ModeAll {
		t.Errorf("Mode = %q, want %q", cfg.Mode, config.ModeAll)
	}
	if cfg.LogLevel != config.Info {
		t.Errorf("LogLevel = %q, want %q", cfg.LogLevel, config.Info)
	}
	if cfg.HTTPAddr != ":8080" {
		t.Errorf("HTTPAddr = %q, want %q", cfg.HTTPAddr, ":8080")
	}
	if cfg.DatabaseURL != "" {
		t.Errorf("DatabaseURL = %q, want empty (no database configured)", cfg.DatabaseURL)
	}
	if cfg.DBMaxConns != 4 {
		t.Errorf("DBMaxConns = %d, want %d", cfg.DBMaxConns, 4)
	}
}

func TestLoadFromEnv(t *testing.T) {
	unsetEnv(t, envKeys...)
	t.Setenv("RELAYD_MODE", "worker")
	t.Setenv("RELAYD_LOG_LEVEL", "debug")
	t.Setenv("RELAYD_HTTP_ADDR", ":9999")

	cfg, err := config.Load("")
	if err != nil {
		t.Fatalf("Load(): unexpected error: %v", err)
	}
	if cfg.Mode != config.ModeWorker {
		t.Errorf("Mode = %q, want %q", cfg.Mode, config.ModeWorker)
	}
	if cfg.LogLevel != config.Debug {
		t.Errorf("LogLevel = %q, want %q", cfg.LogLevel, config.Debug)
	}
	if cfg.HTTPAddr != ":9999" {
		t.Errorf("HTTPAddr = %q, want %q", cfg.HTTPAddr, ":9999")
	}
}

func TestLoadModeOverrideWins(t *testing.T) {
	unsetEnv(t, envKeys...)
	t.Setenv("RELAYD_MODE", "all")

	cfg, err := config.Load("api")
	if err != nil {
		t.Fatalf("Load(): unexpected error: %v", err)
	}
	if cfg.Mode != config.ModeAPI {
		t.Errorf("Mode = %q, want %q (flag override must win over env)", cfg.Mode, config.ModeAPI)
	}
}

func TestLoadTrimsAndLowercases(t *testing.T) {
	unsetEnv(t, envKeys...)
	t.Setenv("RELAYD_MODE", " API ")
	t.Setenv("RELAYD_LOG_LEVEL", " WARN ")

	cfg, err := config.Load("")
	if err != nil {
		t.Fatalf("Load(): unexpected error: %v", err)
	}
	if cfg.Mode != config.ModeAPI {
		t.Errorf("Mode = %q, want %q", cfg.Mode, config.ModeAPI)
	}
	if cfg.LogLevel != config.Warn {
		t.Errorf("LogLevel = %q, want %q", cfg.LogLevel, config.Warn)
	}
}

func TestLoadRejectsInvalidMode(t *testing.T) {
	unsetEnv(t, envKeys...)
	t.Setenv("RELAYD_MODE", "bogus")

	_, err := config.Load("")
	if err == nil {
		t.Fatal("Load() with invalid mode: expected error, got nil")
	}
	if !strings.Contains(err.Error(), "mode") {
		t.Errorf("error %q should mention the invalid mode", err)
	}
}

func TestLoadRejectsInvalidLogLevel(t *testing.T) {
	unsetEnv(t, envKeys...)
	t.Setenv("RELAYD_LOG_LEVEL", "verbose")

	_, err := config.Load("")
	if err == nil {
		t.Fatal("Load() with invalid log level: expected error, got nil")
	}
	if !strings.Contains(err.Error(), "log level") {
		t.Errorf("error %q should mention the invalid log level", err)
	}
}

func TestLoadRejectsEmptyHTTPAddr(t *testing.T) {
	unsetEnv(t, envKeys...)
	t.Setenv("RELAYD_HTTP_ADDR", "   ")

	_, err := config.Load("")
	if err == nil {
		t.Fatal("Load() with whitespace-only addr: expected error, got nil")
	}
	if !strings.Contains(err.Error(), "RELAYD_HTTP_ADDR") {
		t.Errorf("error %q should mention RELAYD_HTTP_ADDR", err)
	}
}

func TestLoadRejectsExplicitlyEmptyMode(t *testing.T) {
	// An explicitly-set-but-empty mode is a mistake, not a request for the
	// default; it must fail fast rather than silently run as "all".
	unsetEnv(t, envKeys...)
	t.Setenv("RELAYD_MODE", "")

	_, err := config.Load("")
	if err == nil {
		t.Fatal("Load() with explicit-empty mode: expected error, got nil")
	}
}

func TestLoadDatabaseURL(t *testing.T) {
	// Credential-free DSN on purpose: this test verifies pass-through, not
	// auth, and hardcoded credentials in source are a gosec finding (G101).
	const dsn = "postgres://localhost:5432/relayd?sslmode=disable"
	unsetEnv(t, envKeys...)
	t.Setenv("RELAYD_DATABASE_URL", dsn)

	cfg, err := config.Load("")
	if err != nil {
		t.Fatalf("Load(): unexpected error: %v", err)
	}
	if cfg.DatabaseURL != dsn {
		t.Errorf("DatabaseURL = %q, want the configured DSN", cfg.DatabaseURL)
	}
}

func TestLoadRejectsExplicitlyEmptyDatabaseURL(t *testing.T) {
	// An explicitly-set-but-empty DSN is a mistake (e.g. a truncated .env),
	// not a silent request to run without a database.
	unsetEnv(t, envKeys...)
	t.Setenv("RELAYD_DATABASE_URL", "")

	_, err := config.Load("")
	if err == nil {
		t.Fatal("Load() with explicit-empty RELAYD_DATABASE_URL: expected error, got nil")
	}
	if !strings.Contains(err.Error(), "RELAYD_DATABASE_URL") {
		t.Errorf("error %q should mention RELAYD_DATABASE_URL", err)
	}
}

func TestLoadDBMaxConns(t *testing.T) {
	unsetEnv(t, envKeys...)
	t.Setenv("RELAYD_DB_MAX_CONNS", "16")

	cfg, err := config.Load("")
	if err != nil {
		t.Fatalf("Load(): unexpected error: %v", err)
	}
	if cfg.DBMaxConns != 16 {
		t.Errorf("DBMaxConns = %d, want %d", cfg.DBMaxConns, 16)
	}
}

func TestLoadRejectsInvalidDBMaxConns(t *testing.T) {
	for _, value := range []string{"", "0", "-3", "not-a-number"} {
		t.Run("value="+value, func(t *testing.T) {
			unsetEnv(t, envKeys...)
			t.Setenv("RELAYD_DB_MAX_CONNS", value)

			_, err := config.Load("")
			if err == nil {
				t.Fatalf("Load() with RELAYD_DB_MAX_CONNS=%q: expected error, got nil", value)
			}
			if !strings.Contains(err.Error(), "RELAYD_DB_MAX_CONNS") {
				t.Errorf("error %q should mention RELAYD_DB_MAX_CONNS", err)
			}
		})
	}
}

func TestLoadMasterKey(t *testing.T) {
	unsetEnv(t, envKeys...)
	key := base64.StdEncoding.EncodeToString(make([]byte, 32))
	t.Setenv("RELAYD_MASTER_KEY", key)

	cfg, err := config.Load("")
	if err != nil {
		t.Fatalf("Load() with a valid master key: unexpected error: %v", err)
	}
	if cfg.MasterKey != key {
		t.Error("MasterKey was not carried through from the environment")
	}
}

func TestLoadRejectsMalformedMasterKey(t *testing.T) {
	cases := map[string]string{
		"not base64":   "definitely not base64!",
		"wrong length": base64.StdEncoding.EncodeToString(make([]byte, 16)),
	}
	for name, value := range cases {
		t.Run(name, func(t *testing.T) {
			unsetEnv(t, envKeys...)
			t.Setenv("RELAYD_MASTER_KEY", value)

			_, err := config.Load("")
			if err == nil {
				t.Fatalf("Load() with master key case %q: expected error, got nil", name)
			}
			if !strings.Contains(err.Error(), "RELAYD_MASTER_KEY") {
				t.Errorf("error %q should mention RELAYD_MASTER_KEY", err)
			}
			// Configuration values are secrets; a startup error is logged.
			if strings.Contains(err.Error(), value) {
				t.Errorf("error %q leaks the configured value", err)
			}
		})
	}
}

func TestLoadRejectsExplicitlyEmptyMasterKey(t *testing.T) {
	// An explicitly-set-but-empty key is a mistake, not a request to run
	// without an envelope; the process must refuse to start.
	unsetEnv(t, envKeys...)
	t.Setenv("RELAYD_MASTER_KEY", "")

	_, err := config.Load("")
	if err == nil {
		t.Fatal("Load() with explicit-empty RELAYD_MASTER_KEY: expected error, got nil")
	}
	if !strings.Contains(err.Error(), "RELAYD_MASTER_KEY") {
		t.Errorf("error %q should mention RELAYD_MASTER_KEY", err)
	}
}

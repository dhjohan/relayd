package config_test

import (
	"encoding/base64"
	"os"
	"strings"
	"testing"

	"github.com/dhjohan/relayd/internal/config"
)

const testDSN = "postgres://localhost:5432/relayd?sslmode=disable"

var envKeys = []string{
	"RELAYD_MODE",
	"RELAYD_LOG_LEVEL",
	"RELAYD_HTTP_ADDR",
	"RELAYD_DATABASE_URL",
	"RELAYD_DB_MAX_CONNS",
	"RELAYD_MASTER_KEY",
}

func testMasterKey() string {
	return base64.StdEncoding.EncodeToString(make([]byte, 32))
}

func unsetEnv(t *testing.T, keys ...string) {
	t.Helper()
	for _, key := range keys {
		if old, ok := os.LookupEnv(key); ok {
			t.Cleanup(func() { _ = os.Setenv(key, old) })
		}
		_ = os.Unsetenv(key)
	}
}

func setRequiredBaseline(t *testing.T) {
	t.Helper()
	unsetEnv(t, envKeys...)
	t.Setenv("RELAYD_DATABASE_URL", testDSN)
	t.Setenv("RELAYD_MASTER_KEY", testMasterKey())
}

func TestLoadDefaults(t *testing.T) {
	setRequiredBaseline(t)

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
	if cfg.DatabaseURL != testDSN {
		t.Errorf("DatabaseURL = %q, want %q", cfg.DatabaseURL, testDSN)
	}
	if cfg.DBMaxConns != 4 {
		t.Errorf("DBMaxConns = %d, want %d", cfg.DBMaxConns, 4)
	}
	if cfg.MasterKey != testMasterKey() {
		t.Error("MasterKey was not carried through")
	}
}

func TestLoadFromEnv(t *testing.T) {
	setRequiredBaseline(t)
	t.Setenv("RELAYD_MODE", "worker")
	t.Setenv("RELAYD_LOG_LEVEL", "debug")
	t.Setenv("RELAYD_HTTP_ADDR", ":9999")

	cfg, err := config.Load("")
	if err != nil {
		t.Fatalf("Load(): unexpected error: %v", err)
	}
	if cfg.Mode != config.ModeWorker || cfg.LogLevel != config.Debug || cfg.HTTPAddr != ":9999" {
		t.Errorf("unexpected config: %+v", cfg)
	}
}

func TestLoadModeOverrideWins(t *testing.T) {
	setRequiredBaseline(t)
	t.Setenv("RELAYD_MODE", "all")

	cfg, err := config.Load("api")
	if err != nil {
		t.Fatalf("Load(): unexpected error: %v", err)
	}
	if cfg.Mode != config.ModeAPI {
		t.Errorf("Mode = %q, want %q", cfg.Mode, config.ModeAPI)
	}
}

func TestLoadTrimsAndLowercases(t *testing.T) {
	setRequiredBaseline(t)
	t.Setenv("RELAYD_MODE", " API ")
	t.Setenv("RELAYD_LOG_LEVEL", " WARN ")

	cfg, err := config.Load("")
	if err != nil {
		t.Fatalf("Load(): unexpected error: %v", err)
	}
	if cfg.Mode != config.ModeAPI || cfg.LogLevel != config.Warn {
		t.Errorf("unexpected Mode/LogLevel: %q/%q", cfg.Mode, cfg.LogLevel)
	}
}

func TestLoadRejectsInvalidMode(t *testing.T) {
	setRequiredBaseline(t)
	t.Setenv("RELAYD_MODE", "bogus")

	_, err := config.Load("")
	if err == nil || !strings.Contains(err.Error(), "mode") {
		t.Fatalf("expected invalid mode error, got %v", err)
	}
}

func TestLoadRejectsInvalidLogLevel(t *testing.T) {
	setRequiredBaseline(t)
	t.Setenv("RELAYD_LOG_LEVEL", "verbose")

	_, err := config.Load("")
	if err == nil || !strings.Contains(err.Error(), "log level") {
		t.Fatalf("expected invalid log level error, got %v", err)
	}
}

func TestLoadRejectsEmptyHTTPAddr(t *testing.T) {
	setRequiredBaseline(t)
	t.Setenv("RELAYD_HTTP_ADDR", "   ")

	_, err := config.Load("")
	if err == nil || !strings.Contains(err.Error(), "RELAYD_HTTP_ADDR") {
		t.Fatalf("expected RELAYD_HTTP_ADDR error, got %v", err)
	}
}

func TestLoadRejectsExplicitlyEmptyMode(t *testing.T) {
	setRequiredBaseline(t)
	t.Setenv("RELAYD_MODE", "")

	if _, err := config.Load(""); err == nil {
		t.Fatal("Load() with explicit-empty mode: expected error, got nil")
	}
}

func TestLoadRequiresDatabaseURLInAllModes(t *testing.T) {
	for _, mode := range []string{"api", "worker", "all"} {
		for _, tc := range []struct {
			name  string
			value string
			unset bool
		}{
			{name: "unset", unset: true},
			{name: "empty", value: ""},
			{name: "whitespace", value: "   "},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				setRequiredBaseline(t)
				if tc.unset {
					_ = os.Unsetenv("RELAYD_DATABASE_URL")
				} else {
					t.Setenv("RELAYD_DATABASE_URL", tc.value)
				}
				_, err := config.Load(mode)
				if err == nil || !strings.Contains(err.Error(), "RELAYD_DATABASE_URL") {
					t.Fatalf("expected RELAYD_DATABASE_URL error for %s/%s, got %v", mode, tc.name, err)
				}
			})
		}
	}
}

func TestLoadRequiresMasterKeyInAllModes(t *testing.T) {
	for _, mode := range []string{"api", "worker", "all"} {
		for _, tc := range []struct {
			name  string
			value string
			unset bool
		}{
			{name: "unset", unset: true},
			{name: "empty", value: ""},
			{name: "whitespace", value: "   "},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				setRequiredBaseline(t)
				if tc.unset {
					_ = os.Unsetenv("RELAYD_MASTER_KEY")
				} else {
					t.Setenv("RELAYD_MASTER_KEY", tc.value)
				}
				_, err := config.Load(mode)
				if err == nil || !strings.Contains(err.Error(), "RELAYD_MASTER_KEY") {
					t.Fatalf("expected RELAYD_MASTER_KEY error for %s/%s, got %v", mode, tc.name, err)
				}
			})
		}
	}
}

func TestLoadDBMaxConns(t *testing.T) {
	setRequiredBaseline(t)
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
			setRequiredBaseline(t)
			t.Setenv("RELAYD_DB_MAX_CONNS", value)

			_, err := config.Load("")
			if err == nil || !strings.Contains(err.Error(), "RELAYD_DB_MAX_CONNS") {
				t.Fatalf("expected RELAYD_DB_MAX_CONNS error for %q, got %v", value, err)
			}
		})
	}
}

func TestLoadRejectsMalformedMasterKey(t *testing.T) {
	cases := map[string]string{
		"not base64":   "definitely not base64!",
		"wrong length": base64.StdEncoding.EncodeToString(make([]byte, 16)),
	}
	for name, value := range cases {
		t.Run(name, func(t *testing.T) {
			setRequiredBaseline(t)
			t.Setenv("RELAYD_MASTER_KEY", value)

			_, err := config.Load("")
			if err == nil || !strings.Contains(err.Error(), "RELAYD_MASTER_KEY") {
				t.Fatalf("expected RELAYD_MASTER_KEY error for %q, got %v", name, err)
			}
			if strings.Contains(err.Error(), value) {
				t.Errorf("error %q leaks the configured value", err)
			}
		})
	}
}

func TestLoadAdmin(t *testing.T) {
	unsetEnv(t, envKeys...)
	t.Setenv("RELAYD_DATABASE_URL", testDSN)

	cfg, err := config.LoadAdmin()
	if err != nil {
		t.Fatalf("LoadAdmin() without RELAYD_MASTER_KEY: unexpected error: %v", err)
	}
	if cfg.DatabaseURL != testDSN || cfg.DBMaxConns != 4 || cfg.LogLevel != config.Info {
		t.Errorf("unexpected admin config: %+v", cfg)
	}

	_ = os.Unsetenv("RELAYD_DATABASE_URL")
	if _, err := config.LoadAdmin(); err == nil || !strings.Contains(err.Error(), "RELAYD_DATABASE_URL") {
		t.Fatalf("LoadAdmin() without RELAYD_DATABASE_URL: got %v", err)
	}
}

func TestLoadAdminLogLevel(t *testing.T) {
	unsetEnv(t, envKeys...)
	t.Setenv("RELAYD_DATABASE_URL", testDSN)
	t.Setenv("RELAYD_LOG_LEVEL", "debug")
	t.Setenv("RELAYD_DB_MAX_CONNS", "8")

	cfg, err := config.LoadAdmin()
	if err != nil {
		t.Fatalf("LoadAdmin(): unexpected error: %v", err)
	}
	if cfg.LogLevel != config.Debug || cfg.DBMaxConns != 8 {
		t.Errorf("unexpected admin config: %+v", cfg)
	}
}

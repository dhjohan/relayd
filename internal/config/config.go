// Package config loads and validates relayd runtime configuration from the
// environment. Configuration fails fast: an invalid value is a startup error,
// never a silently ignored default.
//
// More fields (worker tuning) land with the steps that consume them; this
// package stays limited to what actually runs.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/dhjohan/relayd/internal/crypto"
)

// Mode selects which relayd surfaces run in one process.
type Mode string

// Supported modes.
const (
	ModeAPI    Mode = "api"
	ModeWorker Mode = "worker"
	ModeAll    Mode = "all"
)

// LogLevel names the supported structured-log levels.
type LogLevel string

// Supported log levels.
const (
	Debug LogLevel = "debug"
	Info  LogLevel = "info"
	Warn  LogLevel = "warn"
	Error LogLevel = "error"
)

// Config is the validated runtime configuration.
type Config struct {
	Mode     Mode
	LogLevel LogLevel
	HTTPAddr string

	// DatabaseURL is the Postgres DSN. Empty means "no database configured":
	// the process still serves its health endpoints, and readiness reports
	// ready without a dependency check. The control-plane API (a later step)
	// will make this required. An explicitly-set-but-empty value is a startup
	// error, not a request to disable the database.
	DatabaseURL string

	// DBMaxConns bounds the pgxpool size. It is only meaningful when
	// DatabaseURL is set; RELAYD_DB_MAX_CONNS unset yields
	// defaultDBMaxConns.
	DBMaxConns int32

	// MasterKey is the base64-encoded 32-byte AES-256-GCM key for the secret
	// envelope. Empty means "not configured": the envelope has no consumer
	// until the control-plane API lands and makes this required. An
	// explicitly-set-but-blank value is a startup error, not a request to run
	// without encryption.
	MasterKey string
}

// Load reads configuration from the environment, applies defaults, and
// validates. modeOverride (e.g. the --mode flag) wins over RELAYD_MODE when
// non-empty. It returns an error for any invalid value.
func Load(modeOverride string) (Config, error) {
	mode := modeOverride
	if strings.TrimSpace(mode) == "" {
		mode = getenv("RELAYD_MODE", string(ModeAll))
	}

	cfg := Config{
		Mode:     Mode(strings.ToLower(strings.TrimSpace(mode))),
		LogLevel: LogLevel(strings.ToLower(strings.TrimSpace(getenv("RELAYD_LOG_LEVEL", string(Info))))),
		HTTPAddr: strings.TrimSpace(getenv("RELAYD_HTTP_ADDR", ":8080")),
	}

	// DatabaseURL is optional at this step (the health endpoints work without
	// it), but an explicitly-set-but-empty value is a mistake to surface, so
	// it is read with LookupEnv rather than defaulted away.
	if v, ok := os.LookupEnv("RELAYD_DATABASE_URL"); ok {
		cfg.DatabaseURL = strings.TrimSpace(v)
		if cfg.DatabaseURL == "" {
			return Config{}, fmt.Errorf("RELAYD_DATABASE_URL must not be empty")
		}
	}

	cfg.DBMaxConns = defaultDBMaxConns
	if v, ok := os.LookupEnv("RELAYD_DB_MAX_CONNS"); ok {
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			return Config{}, fmt.Errorf("RELAYD_DB_MAX_CONNS must not be empty")
		}
		n, err := strconv.ParseInt(trimmed, 10, 32)
		if err != nil {
			return Config{}, fmt.Errorf("invalid RELAYD_DB_MAX_CONNS %q: %w", trimmed, err)
		}
		if n < 1 {
			return Config{}, fmt.Errorf("RELAYD_DB_MAX_CONNS must be at least 1, got %d", n)
		}
		cfg.DBMaxConns = int32(n)
	}

	cfg.MasterKey = ""
	if v, ok := os.LookupEnv("RELAYD_MASTER_KEY"); ok {
		cfg.MasterKey = strings.TrimSpace(v)
		if cfg.MasterKey == "" {
			return Config{}, fmt.Errorf("RELAYD_MASTER_KEY must not be empty")
		}
	}

	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// defaultDBMaxConns is the pool ceiling when RELAYD_DB_MAX_CONNS is unset. It
// is intentionally modest: Postgres connections are expensive, and the load
// tests (a later step) will inform a better default.
const defaultDBMaxConns int32 = 4

// validate rejects unknown modes, log levels, and an empty listen address.
func (c Config) validate() error {
	switch c.Mode {
	case ModeAPI, ModeWorker, ModeAll:
	default:
		return fmt.Errorf("invalid mode %q: want one of api, worker, all", c.Mode)
	}

	switch c.LogLevel {
	case Debug, Info, Warn, Error:
	default:
		return fmt.Errorf("invalid log level %q: want one of debug, info, warn, error", c.LogLevel)
	}

	if c.HTTPAddr == "" {
		return fmt.Errorf("RELAYD_HTTP_ADDR must not be empty")
	}

	// Validation lives in crypto so the envelope and the config agree on what
	// a usable key is. The value never appears in the error.
	if c.MasterKey != "" {
		if _, err := crypto.ParseMasterKey(c.MasterKey); err != nil {
			return fmt.Errorf("RELAYD_MASTER_KEY: %w", err)
		}
	}
	return nil
}

// getenv returns the trimmed environment value for key, or fallback when the
// variable is truly unset. A variable that is set but empty or whitespace-only
// is returned trimmed (i.e. as ""), which validation then rejects: an explicit
// but blank value is a mistake to surface at startup, not to silently replace
// with a default.
func getenv(key, fallback string) string {
	v, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}
	return strings.TrimSpace(v)
}

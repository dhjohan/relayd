// Package config loads and validates relayd runtime configuration from the
// environment. Configuration fails fast: an invalid value is a startup error,
// never a silently ignored default.
//
// More fields (database, worker tuning, crypto master key) land with the
// steps that consume them; this package stays limited to what actually runs.
package config

import (
	"fmt"
	"os"
	"strings"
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

	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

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

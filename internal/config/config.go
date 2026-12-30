// Package config loads and validates relayd runtime configuration from the
// environment. Configuration fails fast: a missing or invalid value is a
// startup error, never a silently ignored default.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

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

// defaultDBMaxConns is the pool ceiling when RELAYD_DB_MAX_CONNS is unset.
const defaultDBMaxConns int32 = 4

// defaultWorkerConcurrency is the delivery send-goroutine bound when
// RELAYD_WORKER_CONCURRENCY is unset.
const defaultWorkerConcurrency = 64

// defaultWorkerPollInterval and defaultShutdownTimeout back
// RELAYD_WORKER_POLL_INTERVAL and RELAYD_SHUTDOWN_TIMEOUT.
const (
	defaultWorkerPollInterval = 100 * time.Millisecond
	defaultShutdownTimeout    = 15 * time.Second
)

// Config is the validated runtime configuration for server modes.
//
// Both RELAYD_DATABASE_URL and RELAYD_MASTER_KEY are required in all modes.
// An explicitly-set-but-empty value for either is a startup error, not a
// request to run without the dependency.
type Config struct {
	Mode        Mode
	LogLevel    LogLevel
	HTTPAddr    string
	DatabaseURL string
	DBMaxConns  int32
	MasterKey   string
	// WorkerConcurrency bounds the delivery worker's concurrent sends
	// (RELAYD_WORKER_CONCURRENCY).
	WorkerConcurrency int
	// WorkerPollInterval is the delivery worker's idle delay between claims
	// (RELAYD_WORKER_POLL_INTERVAL).
	WorkerPollInterval time.Duration
	// ShutdownTimeout bounds the graceful shutdown of the HTTP server and the
	// worker's in-flight sends (RELAYD_SHUTDOWN_TIMEOUT).
	ShutdownTimeout time.Duration
	// AllowPrivateIPs disables the sender's SSRF guard so local development
	// and Docker Compose can deliver to loopback/private receivers
	// (RELAYD_ALLOW_PRIVATE_IPS). Production must leave it false.
	AllowPrivateIPs bool
}

// AdminConfig is the validated configuration for database-only CLI commands
// such as "relayd admin create-tenant". It requires RELAYD_DATABASE_URL only,
// so operators do not need RELAYD_MASTER_KEY to provision tenants.
type AdminConfig struct {
	LogLevel    LogLevel
	DatabaseURL string
	DBMaxConns  int32
}

// Load reads configuration from the environment, applies defaults, and
// validates. modeOverride (e.g. the --mode flag) wins over RELAYD_MODE when
// non-empty. Both RELAYD_DATABASE_URL and RELAYD_MASTER_KEY are required in
// all modes.
func Load(modeOverride string) (Config, error) {
	mode := modeOverride
	if strings.TrimSpace(mode) == "" {
		mode = getenv("RELAYD_MODE", string(ModeAll))
	}

	dbURL, err := requiredEnv("RELAYD_DATABASE_URL")
	if err != nil {
		return Config{}, err
	}
	dbMaxConns, err := parseDBMaxConns()
	if err != nil {
		return Config{}, err
	}
	masterKey, err := requiredEnv("RELAYD_MASTER_KEY")
	if err != nil {
		return Config{}, err
	}
	workerConcurrency, err := parseWorkerConcurrency()
	if err != nil {
		return Config{}, err
	}
	allowPrivateIPs, err := parseAllowPrivateIPs()
	if err != nil {
		return Config{}, err
	}
	pollInterval, err := parseDurationEnv("RELAYD_WORKER_POLL_INTERVAL", defaultWorkerPollInterval, time.Millisecond)
	if err != nil {
		return Config{}, err
	}
	shutdownTimeout, err := parseDurationEnv("RELAYD_SHUTDOWN_TIMEOUT", defaultShutdownTimeout, time.Second)
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		Mode:               Mode(strings.ToLower(strings.TrimSpace(mode))),
		LogLevel:           LogLevel(strings.ToLower(strings.TrimSpace(getenv("RELAYD_LOG_LEVEL", string(Info))))),
		HTTPAddr:           strings.TrimSpace(getenv("RELAYD_HTTP_ADDR", ":8080")),
		DatabaseURL:        dbURL,
		DBMaxConns:         dbMaxConns,
		MasterKey:          masterKey,
		WorkerConcurrency:  workerConcurrency,
		WorkerPollInterval: pollInterval,
		ShutdownTimeout:    shutdownTimeout,
		AllowPrivateIPs:    allowPrivateIPs,
	}

	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// LoadAdmin reads database-only configuration for administrative subcommands.
func LoadAdmin() (AdminConfig, error) {
	dbURL, err := requiredEnv("RELAYD_DATABASE_URL")
	if err != nil {
		return AdminConfig{}, err
	}
	dbMaxConns, err := parseDBMaxConns()
	if err != nil {
		return AdminConfig{}, err
	}
	level := LogLevel(strings.ToLower(strings.TrimSpace(getenv("RELAYD_LOG_LEVEL", string(Info)))))
	if err := validateLogLevel(level); err != nil {
		return AdminConfig{}, err
	}
	return AdminConfig{
		LogLevel:    level,
		DatabaseURL: dbURL,
		DBMaxConns:  dbMaxConns,
	}, nil
}

func (c Config) validate() error {
	switch c.Mode {
	case ModeAPI, ModeWorker, ModeAll:
	default:
		return fmt.Errorf("invalid mode %q: want one of api, worker, all", c.Mode)
	}

	if err := validateLogLevel(c.LogLevel); err != nil {
		return err
	}

	if c.HTTPAddr == "" {
		return fmt.Errorf("RELAYD_HTTP_ADDR must not be empty")
	}

	if c.DatabaseURL == "" {
		return fmt.Errorf("RELAYD_DATABASE_URL must not be empty")
	}

	// Validation lives in crypto so the envelope and config agree on what a
	// usable key is. The value never appears in the error.
	if _, err := crypto.ParseMasterKey(c.MasterKey); err != nil {
		return fmt.Errorf("RELAYD_MASTER_KEY: %w", err)
	}
	return nil
}

func validateLogLevel(level LogLevel) error {
	switch level {
	case Debug, Info, Warn, Error:
		return nil
	default:
		return fmt.Errorf("invalid log level %q: want one of debug, info, warn, error", level)
	}
}

func requiredEnv(key string) (string, error) {
	v, ok := os.LookupEnv(key)
	if !ok {
		return "", fmt.Errorf("%s is required", key)
	}
	trimmed := strings.TrimSpace(v)
	if trimmed == "" {
		return "", fmt.Errorf("%s must not be empty", key)
	}
	return trimmed, nil
}

func parseDBMaxConns() (int32, error) {
	v, ok := os.LookupEnv("RELAYD_DB_MAX_CONNS")
	if !ok {
		return defaultDBMaxConns, nil
	}
	trimmed := strings.TrimSpace(v)
	if trimmed == "" {
		return 0, fmt.Errorf("RELAYD_DB_MAX_CONNS must not be empty")
	}
	n, err := strconv.ParseInt(trimmed, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid RELAYD_DB_MAX_CONNS %q: %w", trimmed, err)
	}
	if n < 1 {
		return 0, fmt.Errorf("RELAYD_DB_MAX_CONNS must be at least 1, got %d", n)
	}
	return int32(n), nil
}

// parseWorkerConcurrency reads RELAYD_WORKER_CONCURRENCY: the maximum number
// of concurrent delivery sends per worker replica.
func parseWorkerConcurrency() (int, error) {
	v, ok := os.LookupEnv("RELAYD_WORKER_CONCURRENCY")
	if !ok {
		return defaultWorkerConcurrency, nil
	}
	trimmed := strings.TrimSpace(v)
	if trimmed == "" {
		return 0, fmt.Errorf("RELAYD_WORKER_CONCURRENCY must not be empty")
	}
	n, err := strconv.Atoi(trimmed)
	if err != nil {
		return 0, fmt.Errorf("invalid RELAYD_WORKER_CONCURRENCY %q: %w", trimmed, err)
	}
	if n < 1 {
		return 0, fmt.Errorf("RELAYD_WORKER_CONCURRENCY must be at least 1, got %d", n)
	}
	return n, nil
}

// parseAllowPrivateIPs reads RELAYD_ALLOW_PRIVATE_IPS, the SSRF-guard
// override for local development and Docker Compose. It is strict boolean:
// anything other than true/false (explicitly set) is a startup error, because
// silently misparsing a security toggle is how guards get disabled by
// accident.
func parseAllowPrivateIPs() (bool, error) {
	v, ok := os.LookupEnv("RELAYD_ALLOW_PRIVATE_IPS")
	if !ok {
		return false, nil
	}
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	case "":
		return false, fmt.Errorf("RELAYD_ALLOW_PRIVATE_IPS must not be empty")
	default:
		return false, fmt.Errorf("invalid RELAYD_ALLOW_PRIVATE_IPS %q: want true or false", v)
	}
}

// parseDurationEnv reads a time.ParseDuration value that must be at least
// min. Unset yields def; an explicitly blank value is an error, matching the
// other numeric knobs.
func parseDurationEnv(key string, def, min time.Duration) (time.Duration, error) {
	v, ok := os.LookupEnv(key)
	if !ok {
		return def, nil
	}
	trimmed := strings.TrimSpace(v)
	if trimmed == "" {
		return 0, fmt.Errorf("%s must not be empty", key)
	}
	d, err := time.ParseDuration(trimmed)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", key, trimmed, err)
	}
	if d < min {
		return 0, fmt.Errorf("%s must be at least %s, got %s", key, min, d)
	}
	return d, nil
}

// getenv returns the trimmed environment value for key, or fallback when the
// variable is truly unset. An explicit blank value is returned as "" so
// validation rejects it instead of silently defaulting.
func getenv(key, fallback string) string {
	v, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}
	return strings.TrimSpace(v)
}

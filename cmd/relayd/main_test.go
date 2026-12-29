package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/dhjohan/relayd/internal/config"
)

// TestNewLoggerLevelFiltering verifies that newLogger maps each configured
// level to the matching slog threshold: records below the level are dropped,
// records at or above it are emitted as JSON. This is the operator's contract
// for log volume, so a mis-mapped level is a real bug.
func TestNewLoggerLevelFiltering(t *testing.T) {
	tests := []struct {
		level     config.LogLevel
		wantDebug bool
		wantInfo  bool
		wantWarn  bool
		wantError bool
	}{
		{level: config.Debug, wantDebug: true, wantInfo: true, wantWarn: true, wantError: true},
		{level: config.Info, wantDebug: false, wantInfo: true, wantWarn: true, wantError: true},
		{level: config.Warn, wantDebug: false, wantInfo: false, wantWarn: true, wantError: true},
		{level: config.Error, wantDebug: false, wantInfo: false, wantWarn: false, wantError: true},
	}

	for _, tt := range tests {
		t.Run(string(tt.level), func(t *testing.T) {
			var buf bytes.Buffer
			logger := newLogger(tt.level, &buf)

			logger.Debug("debug-msg")
			logger.Info("info-msg")
			logger.Warn("warn-msg")
			logger.Error("error-msg")

			out := buf.String()
			check := func(name, msg string, want bool) {
				got := strings.Contains(out, msg)
				if got != want {
					t.Errorf("%s record present = %v, want %v (output: %q)", name, got, want, out)
				}
			}
			check("debug", "debug-msg", tt.wantDebug)
			check("info", "info-msg", tt.wantInfo)
			check("warn", "warn-msg", tt.wantWarn)
			check("error", "error-msg", tt.wantError)

			// Whatever is emitted must be valid JSON with a level field.
			for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
				if line == "" {
					continue
				}
				var rec map[string]any
				if err := json.Unmarshal([]byte(line), &rec); err != nil {
					t.Errorf("emitted line is not JSON: %v (%q)", err, line)
					continue
				}
				if _, ok := rec["level"]; !ok {
					t.Errorf("emitted record lacks a level field: %q", line)
				}
			}
		})
	}
}

// TestDispatchAdminValidation covers the admin subcommand entry path: flag
// parsing, required --name, unknown subcommands, and positional argument
// rejection. It does not touch the database.
func TestDispatchAdminValidation(t *testing.T) {
	var out, errBuf strings.Builder

	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "no subcommand", args: []string{"admin"}, want: "admin subcommand required"},
		{name: "unknown subcommand", args: []string{"admin", "bogus"}, want: "unknown admin subcommand"},
		{name: "missing name", args: []string{"admin", "create-tenant"}, want: "--name is required"},
		{name: "positional args", args: []string{"admin", "create-tenant", "--name", "acme", "extra"}, want: "unexpected positional arguments"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out.Reset()
			errBuf.Reset()
			err := dispatch(tt.args, &out, &errBuf)
			if err == nil {
				t.Fatalf("dispatch(%v): expected error, got nil", tt.args)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("dispatch(%v) error = %q, want %q", tt.args, err.Error(), tt.want)
			}
			if out.String() != "" {
				t.Errorf("dispatch(%v) wrote to stdout: %q", tt.args, out.String())
			}
		})
	}
}

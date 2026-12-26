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

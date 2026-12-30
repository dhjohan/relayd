package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dhjohan/relayd/internal/store"
)

// Outcome-store validation runs before any database access, so these checks
// work with a nil pool: a malformed attempt must be rejected at the boundary,
// never halfway into a transaction.
func TestOutcomeValidation(t *testing.T) {
	s := store.NewOutcomeStore(nil)
	valid := store.AttemptResult{
		DeliveryID: "00000000-0000-0000-0000-000000000001",
		WorkerID:   "worker-1",
		AttemptNum: 1,
	}

	tests := []struct {
		name   string
		mutate func(r store.AttemptResult) store.AttemptResult
	}{
		{"empty delivery id", func(r store.AttemptResult) store.AttemptResult { r.DeliveryID = ""; return r }},
		{"non-uuid delivery id", func(r store.AttemptResult) store.AttemptResult { r.DeliveryID = "nope"; return r }},
		{"empty worker id", func(r store.AttemptResult) store.AttemptResult { r.WorkerID = ""; return r }},
		{"zero attempt number", func(r store.AttemptResult) store.AttemptResult { r.AttemptNum = 0; return r }},
		{"negative attempt number", func(r store.AttemptResult) store.AttemptResult { r.AttemptNum = -1; return r }},
	}
	for _, tc := range tests {
		t.Run("complete "+tc.name, func(t *testing.T) {
			if err := s.Complete(context.Background(), tc.mutate(valid)); !errors.Is(err, store.ErrInvalidInput) {
				t.Fatalf("Complete() err = %v, want ErrInvalidInput", err)
			}
		})
		t.Run("reschedule "+tc.name, func(t *testing.T) {
			if _, err := s.Reschedule(context.Background(), tc.mutate(valid), store.DefaultRetryDelay); !errors.Is(err, store.ErrInvalidInput) {
				t.Fatalf("Reschedule() err = %v, want ErrInvalidInput", err)
			}
		})
	}

	t.Run("reschedule negative delay", func(t *testing.T) {
		if _, err := s.Reschedule(context.Background(), valid, -time.Second); !errors.Is(err, store.ErrInvalidInput) {
			t.Fatalf("Reschedule(-1s) err = %v, want ErrInvalidInput", err)
		}
	})
	t.Run("reschedule over-long delay", func(t *testing.T) {
		if _, err := s.Reschedule(context.Background(), valid, 25*time.Hour); !errors.Is(err, store.ErrInvalidInput) {
			t.Fatalf("Reschedule(25h) err = %v, want ErrInvalidInput", err)
		}
	})

	t.Run("release empty worker id", func(t *testing.T) {
		if _, err := s.Release(context.Background(), []string{valid.DeliveryID}, ""); !errors.Is(err, store.ErrInvalidInput) {
			t.Fatalf("Release() err = %v, want ErrInvalidInput", err)
		}
	})
	t.Run("release non-uuid id", func(t *testing.T) {
		if _, err := s.Release(context.Background(), []string{"garbage"}, "worker-1"); !errors.Is(err, store.ErrInvalidInput) {
			t.Fatalf("Release() err = %v, want ErrInvalidInput", err)
		}
	})
	t.Run("release empty list is a no-op", func(t *testing.T) {
		n, err := s.Release(context.Background(), nil, "worker-1")
		if err != nil {
			t.Fatalf("Release(nil): %v", err)
		}
		if n != 0 {
			t.Fatalf("Release(nil) = %d, want 0", n)
		}
	})
}

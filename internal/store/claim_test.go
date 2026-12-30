package store_test

import (
	"context"
	"errors"
	"testing"

	"github.com/dhjohan/relayd/internal/store"
)

// Claim must reject a blank worker identity before touching the database: a
// claim without an owner is an ambiguous lease that nothing can renew or
// reclaim. This is a validation-order test (nil pool must never be reached).
func TestClaimRejectsEmptyWorkerID(t *testing.T) {
	s := store.NewClaimStore(nil)
	for _, id := range []string{"", "   ", "\t\n"} {
		if _, err := s.Claim(context.Background(), id, 10); !errors.Is(err, store.ErrInvalidInput) {
			t.Errorf("Claim(workerID=%q) err = %v, want ErrInvalidInput", id, err)
		}
	}
}

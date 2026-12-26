package clock_test

import (
	"testing"
	"time"

	"github.com/dhjohan/relayd/internal/clock"
)

func TestRealClockNow(t *testing.T) {
	c := clock.RealClock{}

	before := time.Now()
	got := c.Now()
	after := time.Now()

	if got.Before(before.Add(-time.Second)) || got.After(after.Add(time.Second)) {
		t.Errorf("Now() = %v, want a time within [%v, %v]", got, before, after)
	}
	if got.Location() != time.UTC {
		t.Errorf("Now() location = %v, want UTC", got.Location())
	}
}

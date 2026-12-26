// Package clock is the seam between time-dependent relayd components and
// the wall clock. Production code takes a Clock and never calls time.Now
// directly, so tests can drive time deterministically.
//
// The first consumers are the store's lease and reaper logic (claiming,
// lease expiry, backoff); this package lands with the database layer per
// the implementation plan.
package clock

import "time"

// Clock reports the current time.
type Clock interface {
	Now() time.Time
}

// RealClock reads the system clock.
type RealClock struct{}

// Now returns the current wall-clock time in UTC.
func (RealClock) Now() time.Time { return time.Now().UTC() }

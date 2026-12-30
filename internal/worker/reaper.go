package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/dhjohan/relayd/internal/store"
)

// DefaultReaperInterval is how often the lease reaper runs.
const DefaultReaperInterval = 10 * time.Second

// Reaper reclaims deliveries whose processing lease expired — the recovery
// path for workers that died mid-send (crash, kill -9, network partition).
// Without it, a lost worker would strand its claimed deliveries in
// 'processing' forever; with it, the queue is at-least-once: every delivery
// is eventually retried or dead-lettered.
type Reaper struct {
	outcomes *store.OutcomeStore
	interval time.Duration
	log      *slog.Logger
}

// NewReaper constructs a Reaper; a non-positive interval falls back to the
// default.
func NewReaper(outcomes *store.OutcomeStore, interval time.Duration, log *slog.Logger) *Reaper {
	if interval <= 0 {
		interval = DefaultReaperInterval
	}
	if log == nil {
		log = slog.Default()
	}
	return &Reaper{outcomes: outcomes, interval: interval, log: log}
}

// Run reaps immediately and then on every tick until ctx is done. The first
// pass shortens recovery after a restart: leases that expired while this
// replica was down are reclaimed at once instead of after one interval.
func (r *Reaper) Run(ctx context.Context) {
	r.reapOnce(ctx)
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		r.reapOnce(ctx)
	}
}

func (r *Reaper) reapOnce(ctx context.Context) {
	n, err := r.outcomes.ReapExpiredLeases(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		r.log.Error("reap expired leases", "err", err)
		return
	}
	if n > 0 {
		r.log.Info("reaped expired leases", "count", n)
	}
}

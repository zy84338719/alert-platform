package worker

import (
	"context"
	"time"

	"github.com/oekit/logx"
)

// LeasedLoop is the shared single-writer background loop: tick, take (or
// renew) the component lease, run the task, release on exit. Five component
// loops (telemetry/retention/escalation/archive/relay) used to hand-roll the
// same ticker + Acquire/release scaffold with drifted guards and log texts.
//
// Acquire nil or Owner empty disables leasing entirely (single-replica dev
// runs): the task runs every tick and nothing is released.
type LeasedLoop struct {
	Interval time.Duration
	// TTL defaults to Interval*3 — the factor every interval-derived lease
	// already chose. Component-configured leases (archive/relay) set it.
	TTL time.Duration
	// Owner is this replica's lease owner id; empty disables leasing.
	Owner string
	// Acquire/Release wire the component's lease port (named lease,
	// escalation single-flight or outbox single-writer — same SQL beneath).
	Acquire func(ctx context.Context, owner string, ttl time.Duration) (bool, error)
	Release func(ctx context.Context, owner string) error
	// LeaseErr optionally records lease-acquire failures (metric counters);
	// the default logs "<Name> lease failed".
	LeaseErr func(ctx context.Context, err error)
	Name     string
	// Task runs while the lease is held. Errors belong to the component — it
	// logs and counts them itself, as before.
	Task func(ctx context.Context)
}

// Run ticks until ctx is done.
func (l LeasedLoop) Run(ctx context.Context) error {
	ticker := time.NewTicker(l.Interval)
	defer ticker.Stop()
	leased := l.Acquire != nil && l.Owner != ""
	if leased {
		defer func() { _ = l.Release(context.Background(), l.Owner) }()
	}
	ttl := l.TTL
	if ttl <= 0 {
		ttl = l.Interval * 3
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if leased {
				ok, err := l.Acquire(ctx, l.Owner, ttl)
				if err != nil {
					if l.LeaseErr != nil {
						l.LeaseErr(ctx, err)
					} else {
						logx.CtxError(ctx, l.Name+" lease failed", logx.ErrKey, err)
					}
					continue
				}
				if !ok {
					continue // another live replica owns this tick
				}
			}
			l.Task(ctx)
		}
	}
}

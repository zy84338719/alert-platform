// Package incident — autoclose: end the lifecycle of incidents whose every
// linked alert has resolved and stayed resolved for a grace period.
//
// Escalation stops paging (MaxStage guard in the escalation package); this is
// what actually closes the door. Without it an incident stays 'open' forever,
// because nothing else moves it: k3s43 accumulated 44 open incidents, 34 of
// them fully resolved, and they kept climbing the on-call ladder until the
// ladder got its own guard.
//
// Closing is bookkeeping only — the alert's own resolution already produced the
// "resolved" notification, so auto-close sends nothing (no duplicate noise).
package incident

import (
	"context"
	"time"

	"github.com/example/alert-platform/internal/application/worker"
	"github.com/oekit/logx"
)

// AutocloseStore is the persistence port (infrastructure/postgres).
type AutocloseStore interface {
	// CloseResolvedIncidents closes every incident whose linked alerts all
	// resolved at least grace ago and returns how many it closed.
	CloseResolvedIncidents(ctx context.Context, grace time.Duration) (int64, error)
}

// AutocloseLeaser is the single-flight lease port.
type AutocloseLeaser interface {
	AcquireLease(ctx context.Context, owner string, ttl time.Duration) (bool, error)
	ReleaseLease(ctx context.Context, owner string) error
}

// Autoclose runs the periodic sweep.
type Autoclose struct {
	store    AutocloseStore
	grace    time.Duration
	interval time.Duration
	owner    string
	leaser   AutocloseLeaser
}

// DefaultAutocloseGrace keeps a flapping pair (resolve → fire again) from
// closing and reopening an incident on every tick.
const DefaultAutocloseGrace = 10 * time.Minute

func NewAutoclose(store AutocloseStore, grace time.Duration, owner string, leaser AutocloseLeaser) *Autoclose {
	if grace <= 0 {
		grace = DefaultAutocloseGrace
	}
	return &Autoclose{store: store, grace: grace, interval: 30 * time.Second, owner: owner, leaser: leaser}
}

func (a *Autoclose) Run(ctx context.Context) error {
	logx.CtxInfo(ctx, "incident autoclose started", "grace", a.grace.String(), "interval", a.interval.String())
	loop := worker.LeasedLoop{Interval: a.interval, Name: "incident-autoclose", Task: a.RunOnce}
	if a.owner != "" && a.leaser != nil {
		loop.Owner = a.owner
		loop.Acquire = a.leaser.AcquireLease
		loop.Release = a.leaser.ReleaseLease
	}
	return loop.Run(ctx)
}

// RunOnce performs one sweep (also the test/ops entry point).
func (a *Autoclose) RunOnce(ctx context.Context) {
	n, err := a.store.CloseResolvedIncidents(ctx, a.grace)
	if err != nil {
		logx.CtxError(ctx, "incident autoclose failed", logx.ErrKey, err)
		return
	}
	if n > 0 {
		logx.CtxInfo(ctx, "incidents auto-closed (all linked alerts resolved)", "closed", n, "grace", a.grace.String())
	}
}

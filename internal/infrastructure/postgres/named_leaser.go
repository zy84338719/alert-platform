package postgres

import (
	"context"
	"time"
)

// NamedLeaser binds ONE component name to its component_leases row.
//
// The plain Store.AcquireLease/ReleaseLease pair is pinned to the
// "escalation.correlate" lease (AUD-008), so it must not be handed to a second
// loop: two components would then fight over a single row and the escalation
// scheduler would starve the newcomer (observed: a rule engine wired with
// Store as its Leaser never got a tick, silently). Each loop gets its own row.
type NamedLeaser struct {
	store *Store
	name  string
}

// NewNamedLeaser binds store to the named lease ("rule.engine", …).
func NewNamedLeaser(store *Store, name string) NamedLeaser {
	return NamedLeaser{store: store, name: name}
}

func (n NamedLeaser) AcquireLease(ctx context.Context, owner string, ttl time.Duration) (bool, error) {
	return n.store.AcquireNamedLease(ctx, n.name, owner, ttl)
}

func (n NamedLeaser) ReleaseLease(ctx context.Context, owner string) error {
	return n.store.ReleaseNamedLease(ctx, n.name, owner)
}

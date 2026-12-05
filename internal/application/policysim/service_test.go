package policysim

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/example/alert-platform/internal/application/policymgmt"
	"github.com/example/alert-platform/internal/application/query"
)

type fakePolicies struct {
	channels []*policymgmt.Channel
	err      error
}

func (f *fakePolicies) ListRoutes(context.Context, string) ([]*policymgmt.Route, error) {
	return nil, f.err
}
func (f *fakePolicies) ListSilences(context.Context, string, bool) ([]*policymgmt.Silence, error) {
	return nil, f.err
}
func (f *fakePolicies) ListChannels(context.Context, string) ([]*policymgmt.Channel, error) {
	return f.channels, f.err
}

type fakeEvents struct{ events []query.Event }

func (f *fakeEvents) ListEvents(context.Context, query.EventFilter) ([]query.Event, error) {
	return f.events, nil
}

type fakeEscal struct{ items []EscalationItem }

func (f *fakeEscal) EscalationPreview(context.Context, string, time.Duration, time.Time) ([]EscalationItem, error) {
	return f.items, nil
}

func TestSimulateValidationAndDefaults(t *testing.T) {
	now := time.Now().UTC()
	svc := NewService(&fakePolicies{}, &fakeEvents{}, &fakeEscal{})
	if _, err := svc.Simulate(context.Background(), "", now, now.Add(time.Hour), 0); err == nil {
		t.Fatal("empty tenant accepted")
	}
	if _, err := svc.Simulate(context.Background(), "t1", now, now, 0); err == nil {
		t.Fatal("empty window accepted")
	}
	if _, err := svc.Simulate(context.Background(), "t1", now.Add(-MaxWindow-time.Minute), now, 0); err == nil {
		t.Fatal("oversized window accepted")
	}
	// Zero from/to get defaults (to=now, from=to-1h) rather than an error.
	rep, err := svc.Simulate(context.Background(), "t1", time.Time{}, time.Time{}, 0)
	if err != nil || rep == nil {
		t.Fatalf("defaults rejected: %v", err)
	}
}

func TestSimulateSkipsLifecycleLessSignalsAndSorts(t *testing.T) {
	base := time.Now().UTC().Add(-time.Hour)
	events := []query.Event{
		{EventID: "b", Signal: "firing", OccurredAt: base.Add(2 * time.Minute)},
		{EventID: "occ", Signal: "occurred", OccurredAt: base.Add(time.Minute)},
		{EventID: "a", Signal: "firing", OccurredAt: base.Add(time.Minute)},
	}
	svc := NewService(&fakePolicies{}, &fakeEvents{events: events}, &fakeEscal{})
	rep, err := svc.Simulate(context.Background(), "t1", base, base.Add(time.Hour), 100)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Skipped != 1 || rep.Evaluated != 2 {
		t.Fatalf("evaluated/skipped = %d/%d, want 2/1", rep.Evaluated, rep.Skipped)
	}
	if rep.Decisions[0].EventID != "a" || rep.Decisions[1].EventID != "b" {
		t.Fatalf("order = %s,%s, want a,b (chronological, id tie-break)", rep.Decisions[0].EventID, rep.Decisions[1].EventID)
	}
	// No route, no default channel: unrouted (empty receivers, version 0).
	if len(rep.Decisions[0].Receivers) != 0 || rep.Decisions[0].PolicyVersion != 0 {
		t.Fatalf("unrouted decision = %+v, want no receivers", rep.Decisions[0])
	}
}

func TestSimulateDefaultChannelFallback(t *testing.T) {
	base := time.Now().UTC().Add(-time.Hour)
	ch := &policymgmt.Channel{ChannelID: "ch-default", Enabled: true, IsDefault: true}
	svc := NewService(&fakePolicies{channels: []*policymgmt.Channel{ch}},
		&fakeEvents{events: []query.Event{{EventID: "e", Signal: "firing", OccurredAt: base}}},
		&fakeEscal{})
	rep, err := svc.Simulate(context.Background(), "t1", base, base.Add(time.Hour), 10)
	if err != nil {
		t.Fatal(err)
	}
	d := rep.Decisions[0]
	if d.MatchedRoute || d.PolicyVersion != 0 || len(d.Receivers) != 1 || d.Receivers[0].ChannelID != "ch-default" {
		t.Fatalf("fallback decision = %+v, want default channel with version 0", d)
	}
}

func TestSimulatePropagatesReaderErrors(t *testing.T) {
	svc := NewService(&fakePolicies{err: errors.New("db down")}, &fakeEvents{}, &fakeEscal{})
	if _, err := svc.Simulate(context.Background(), "t1", time.Time{}, time.Time{}, 10); err == nil {
		t.Fatal("reader error swallowed")
	}
}

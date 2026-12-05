package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/example/alert-platform/internal/application/policymgmt"
	"github.com/example/alert-platform/internal/application/rollout"
)

// P12-007: the rollout gate walks shadow → partial → full → promoted and back
// (rollback = stage shadow). During every stage the previously active route
// keeps delivering — existing notifications are never disturbed — and shadow
// matches leave an audit trail instead of sending.
func TestPolicyRolloutGate(t *testing.T) {
	store, pool := newStoreTest(t)
	ps := NewPolicyStore(pool)
	ctx := context.Background()
	now := time.Now().UTC()

	oldChannel := &policymgmt.Channel{Name: "old", Type: "webhook", WebhookURL: "http://127.0.0.1:19994/a", IsDefault: true}
	newChannel := &policymgmt.Channel{Name: "new", Type: "webhook", WebhookURL: "http://127.0.0.1:19994/b"}
	if err := ps.CreateChannel(ctx, tenantA, "alice", oldChannel); err != nil {
		t.Fatal(err)
	}
	if err := ps.CreateChannel(ctx, tenantA, "alice", newChannel); err != nil {
		t.Fatal(err)
	}
	m := []policymgmt.Matcher{{Name: "ns", Op: "EQ", Value: "demo"}}
	oldRoute := &policymgmt.Route{TenantID: tenantA, Priority: 10, Matchers: m,
		Receivers: []policymgmt.RouteReceiver{{ChannelID: oldChannel.ChannelID, ReceiverID: "old"}}}
	newRoute := &policymgmt.Route{TenantID: tenantA, Priority: 5, Matchers: m,
		Receivers: []policymgmt.RouteReceiver{{ChannelID: newChannel.ChannelID, ReceiverID: "new"}}}
	if err := ps.CreateRoute(ctx, "alice", oldRoute); err != nil {
		t.Fatal(err)
	}
	if err := ps.CreateRoute(ctx, "alice", newRoute); err != nil {
		t.Fatal(err)
	}

	ingest := func(id, cluster string) {
		t.Helper()
		ev := canonical(id, now)
		ev.Resource.ResourceUid = "uid-" + id
		ev.Resource.ClusterId = cluster
		ev.Source.ExternalRuleId = "rule-" + id
		ev.AlertName = "Roll" + id
		ev.EventKey = "ek-" + id
		ev.Labels = map[string]string{"ns": "demo"}
		if _, err := store.ApplyEvent(ctx, ev); err != nil {
			t.Fatalf("ingest %s: %v", id, err)
		}
	}
	channelFor := func(eventID string) string {
		t.Helper()
		var ch string
		if err := pool.QueryRow(ctx, `
			SELECT o.channel_id::text FROM notification_outbox o
			JOIN alert_transitions t ON t.alert_instance_id = o.alert_instance_id
			WHERE t.event_id=$1 ORDER BY o.created_at LIMIT 1`, eventID).Scan(&ch); err != nil {
			t.Fatalf("channel for %s: %v", eventID, err)
		}
		return ch
	}
	shadowAudits := func() int {
		t.Helper()
		var n int
		if err := pool.QueryRow(ctx, `
			SELECT count(*) FROM audit_logs
			WHERE operation='policy.rollout_shadow' AND object_id=$1`, newRoute.PolicyID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	upsert := func(stage string, clusters []string, percent int) {
		t.Helper()
		if _, err := ps.UpsertRollout(ctx, "alice", &rollout.Rollout{
			TenantID: tenantA, PolicyID: newRoute.PolicyID,
			Stage: stage, Clusters: clusters, Percent: percent,
		}); err != nil {
			t.Fatalf("upsert %s: %v", stage, err)
		}
	}

	// 1) shadow: the OLD route delivers; the new route records its would-be match.
	upsert(rollout.StageShadow, nil, 0)
	ingest("r1", "c1")
	if got := channelFor("r1"); got != oldChannel.ChannelID {
		t.Fatalf("shadow: channel = %s, want old", got)
	}
	if shadowAudits() != 1 {
		t.Fatalf("shadow audits = %d, want 1", shadowAudits())
	}

	// 2) partial 100% on cluster c1: c1 → new route, c2 still old.
	upsert(rollout.StagePartial, []string{"c1"}, 100)
	ingest("r2", "c1")
	if got := channelFor("r2"); got != newChannel.ChannelID {
		t.Fatalf("partial c1: channel = %s, want new", got)
	}
	ingest("r3", "c2")
	if got := channelFor("r3"); got != oldChannel.ChannelID {
		t.Fatalf("partial c2: channel = %s, want old (selector)", got)
	}

	// 3) rollback: stage back to shadow → old route delivers again; shadow audit grows.
	upsert(rollout.StageShadow, nil, 0)
	ingest("r4", "c1")
	if got := channelFor("r4"); got != oldChannel.ChannelID {
		t.Fatalf("rollback: channel = %s, want old", got)
	}
	if shadowAudits() != 2 {
		t.Fatalf("shadow audits after rollback = %d, want 2", shadowAudits())
	}

	// 4) full: the new route wins everywhere it matches.
	upsert(rollout.StageFull, nil, 0)
	ingest("r5", "c1")
	if got := channelFor("r5"); got != newChannel.ChannelID {
		t.Fatalf("full: channel = %s, want new", got)
	}

	// 5) promote (delete the gate): the enabled route stays fully active.
	if err := ps.DeleteRollout(ctx, tenantA, newRoute.PolicyID); err != nil {
		t.Fatal(err)
	}
	ingest("r6", "c2")
	if got := channelFor("r6"); got != newChannel.ChannelID {
		t.Fatalf("promoted: channel = %s, want new", got)
	}

	// 6) preview reports the affected surface of a gate: matched = all firing
	// instances matching the route; selected = those the gate admits.
	upsert(rollout.StagePartial, []string{"c1"}, 100)
	pv, err := ps.RolloutPreview(ctx, tenantA, newRoute.PolicyID, now.Add(-time.Hour), now.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if pv.Matched != 6 {
		t.Fatalf("preview matched = %d, want 6", pv.Matched)
	}
	if pv.Selected != 4 { // r1,r2,r4,r5 are cluster c1
		t.Fatalf("preview selected = %d, want 4", pv.Selected)
	}
	if len(pv.SampleIDs) != 4 {
		t.Fatalf("preview sample = %d ids, want 4", len(pv.SampleIDs))
	}
}

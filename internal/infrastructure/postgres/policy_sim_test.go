package postgres

import (
	"context"
	"sort"
	"testing"
	"time"

	"github.com/example/alert-platform/internal/application/policymgmt"
	"github.com/example/alert-platform/internal/application/policysim"
)

// P12-005 acceptance: the simulation over historical events must equal what
// the live pipeline actually enqueued — same receivers, same policy version,
// same silenced status — and it must not write anything.
func TestPolicySimulationParity(t *testing.T) {
	store, pool := newStoreTest(t)
	ps := NewPolicyStore(pool)
	qs := NewQueryStore(pool)
	sim := policysim.NewService(ps, qs, store)
	ctx := context.Background()
	now := time.Now().UTC()

	channel := &policymgmt.Channel{
		Name: "default-hook", Type: "webhook",
		WebhookURL: "http://127.0.0.1:19991/hook", IsDefault: true,
	}
	if err := ps.CreateChannel(ctx, tenantA, "alice", channel); err != nil {
		t.Fatal(err)
	}
	route := &policymgmt.Route{
		TenantID: tenantA, Priority: 10,
		Matchers: []policymgmt.Matcher{{Name: "severity", Op: "EQ", Value: "critical"}},
		Receivers: []policymgmt.RouteReceiver{
			{ChannelID: channel.ChannelID, ReceiverID: "oncall", SendResolved: true},
		},
	}
	if err := ps.CreateRoute(ctx, "alice", route); err != nil {
		t.Fatal(err)
	}
	silence := &policymgmt.Silence{
		TenantID: tenantA,
		Matchers: []policymgmt.Matcher{{Name: "ns", Op: "EQ", Value: "prod"}},
		StartsAt: now.Add(-time.Hour), EndsAt: now.Add(time.Hour),
		CreatedBy: "alice", Reason: "maintenance",
	}
	if err := ps.CreateSilence(ctx, tenantA, "alice", silence); err != nil {
		t.Fatal(err)
	}

	fire := func(id string, labels map[string]string, at time.Time) {
		t.Helper()
		ev := canonical(id, at)
		ev.Resource.ResourceType = "pod"
		ev.Resource.ResourceUid = "uid-" + id
		ev.Source.ExternalRuleId = "rule-" + id
		ev.AlertName = "Sim" + id
		ev.EventKey = "ek-" + id
		ev.Labels = labels
		if _, err := store.ApplyEvent(ctx, ev); err != nil {
			t.Fatalf("fire %s: %v", id, err)
		}
	}
	fire("a", map[string]string{"severity": "critical"}, now.Add(-10*time.Minute))
	fire("b", map[string]string{"ns": "prod", "severity": "critical"}, now.Add(-9*time.Minute))
	fire("c", map[string]string{"severity": "warning"}, now.Add(-8*time.Minute))

	type outboxRow struct {
		channel, receiver, status string
		version                   int64
	}
	actualRows := func(eventID string) []outboxRow {
		t.Helper()
		rows, err := pool.Query(ctx, `
			SELECT o.channel_id::text, o.receiver_id, o.status, o.policy_version
			FROM notification_outbox o
			JOIN alert_transitions t ON t.alert_instance_id = o.alert_instance_id
			WHERE t.event_id=$1`, eventID)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var out []outboxRow
		for rows.Next() {
			var r outboxRow
			if err := rows.Scan(&r.channel, &r.receiver, &r.status, &r.version); err != nil {
				t.Fatal(err)
			}
			out = append(out, r)
		}
		sort.Slice(out, func(i, j int) bool { return out[i].receiver < out[j].receiver })
		return out
	}

	var before int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM notification_outbox`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	report, err := sim.Simulate(ctx, tenantA, now.Add(-time.Hour), now.Add(time.Minute), 100)
	if err != nil {
		t.Fatal(err)
	}
	var after int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM notification_outbox`).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if before != after {
		t.Fatalf("simulation wrote %d outbox rows — must be zero side effects", after-before)
	}

	byEvent := map[string]policysim.Decision{}
	for _, d := range report.Decisions {
		byEvent[d.EventID] = d
	}
	if len(byEvent) != 3 {
		t.Fatalf("decisions = %d, want 3 (%+v)", len(byEvent), report.Decisions)
	}

	check := func(eventID string, wantVersion int64, wantMatched bool, wantSilenced string, wantReceiver string, wantStatus string) {
		t.Helper()
		d := byEvent[eventID]
		if d.PolicyVersion != wantVersion || d.MatchedRoute != wantMatched {
			t.Fatalf("%s: sim version=%d matched=%v, want %d/%v", eventID, d.PolicyVersion, d.MatchedRoute, wantVersion, wantMatched)
		}
		if d.SilencedBy != wantSilenced {
			t.Fatalf("%s: sim silenced_by=%q, want %q", eventID, d.SilencedBy, wantSilenced)
		}
		if len(d.Receivers) != 1 || d.Receivers[0].ReceiverID != wantReceiver || d.Receivers[0].ChannelID != channel.ChannelID {
			t.Fatalf("%s: sim receivers=%+v, want one %s/%s", eventID, d.Receivers, channel.ChannelID, wantReceiver)
		}
		rows := actualRows(eventID)
		if len(rows) != 1 {
			t.Fatalf("%s: actual outbox rows=%d, want 1", eventID, len(rows))
		}
		if rows[0].channel != channel.ChannelID || rows[0].receiver != wantReceiver ||
			rows[0].status != wantStatus || rows[0].version != wantVersion {
			t.Fatalf("%s: actual %+v, want %s/%s/%s/v%d (sim-parity broken)",
				eventID, rows[0], channel.ChannelID, wantReceiver, wantStatus, wantVersion)
		}
	}
	check("a", route.Version, true, "", "oncall", "pending")                   // route match
	check("b", route.Version, true, silence.SilenceID, "oncall", "suppressed") // route + silenced
	check("c", 0, false, "", "default", "pending")                             // default fallback

	// Escalation preview: backdate the incident of "a" past the ladder and it
	// must show up at the window end (read-only).
	if _, err := pool.Exec(ctx, `
		UPDATE incidents SET created_at=now() - interval '10 minutes'
		WHERE id = (SELECT ia.incident_id FROM incident_alerts ia
		            JOIN alert_transitions t ON t.alert_instance_id = ia.alert_instance_id
		            WHERE t.event_id='a' LIMIT 1)`); err != nil {
		t.Fatal(err)
	}
	preview, err := sim.Simulate(ctx, tenantA, now.Add(-time.Hour), now.Add(time.Minute), 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(preview.Escalation) != 1 || preview.Escalation[0].Stage != 0 {
		t.Fatalf("escalation preview = %+v, want the backdated incident at stage 0", preview.Escalation)
	}
}

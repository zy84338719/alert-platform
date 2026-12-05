package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/example/alert-platform/internal/application/policymgmt"
	"github.com/example/alert-platform/internal/application/quality"
)

// P12-009: the noise report measures the same window with correlation against
// the 1:1 baseline (one incident and one default notification per firing
// alert) — and the suppressed count reflects silencing.
func TestQualityNoiseReport(t *testing.T) {
	store, pool := newStoreTest(t)
	ps := NewPolicyStore(pool)
	qs := NewQueryStore(pool)
	ctx := context.Background()
	now := time.Now().UTC()

	// Default channel for the fallback notifications.
	channel := &policymgmt.Channel{Name: "default", Type: "webhook", WebhookURL: "http://127.0.0.1:19993/hook", IsDefault: true}
	if err := ps.CreateChannel(ctx, tenantA, "alice", channel); err != nil {
		t.Fatal(err)
	}
	// A silence covering the "prod" alert only.
	silence := &policymgmt.Silence{
		TenantID: tenantA,
		Matchers: []policymgmt.Matcher{{Name: "ns", Op: "EQ", Value: "prod"}},
		StartsAt: now.Add(-time.Hour), EndsAt: now.Add(time.Hour),
		CreatedBy: "alice", Reason: "maint",
	}
	if err := ps.CreateSilence(ctx, tenantA, "alice", silence); err != nil {
		t.Fatal(err)
	}

	fire := func(id, uid string, labels map[string]string, at time.Time) {
		t.Helper()
		ev := canonical(id, at)
		ev.Resource.ResourceUid = uid
		ev.Source.ExternalRuleId = "rule-" + id
		ev.AlertName = "Noise" + id
		ev.EventKey = "ek-" + id
		ev.Labels = labels
		if _, err := store.ApplyEvent(ctx, ev); err != nil {
			t.Fatalf("fire %s: %v", id, err)
		}
	}
	// Two alerts on one entity (auto-merged into one incident) + one unrelated.
	fire("n1", "shared-uid", map[string]string{"ns": "demo"}, now.Add(-10*time.Minute))
	fire("n2", "shared-uid", map[string]string{"ns": "demo"}, now.Add(-9*time.Minute))
	fire("n3", "other-uid", map[string]string{"ns": "prod"}, now.Add(-8*time.Minute))

	if merged, err := store.CorrelateOnce(ctx); err != nil || merged != 1 {
		t.Fatalf("correlate merged=%d err=%v, want 1", merged, err)
	}

	from, to := now.Add(-time.Hour), now.Add(time.Minute)
	report, err := quality.NewService(qs).Noise(ctx, tenantA, from, to)
	if err != nil {
		t.Fatal(err)
	}
	if report.AlertsFiring != 3 || report.Incidents != 2 {
		t.Fatalf("alerts/incidents = %d/%d, want 3/2", report.AlertsFiring, report.Incidents)
	}
	if report.BaselineIncidents != 3 || report.IncidentReductionRate != 0.3333 {
		t.Fatalf("baseline/reduction = %d/%v, want 3/0.3333", report.BaselineIncidents, report.IncidentReductionRate)
	}
	if report.NotificationsTotal != 3 || report.NotificationsSuppressed != 1 {
		t.Fatalf("notifications = %d/%d, want 3/1 (one silenced)", report.NotificationsTotal, report.NotificationsSuppressed)
	}
	if report.NotificationReductionRate != 0 {
		t.Fatalf("notification reduction = %v, want 0 (one task per alert)", report.NotificationReductionRate)
	}
	// The counters are window-scoped: an empty past window sees nothing.
	past, err := quality.NewService(qs).Noise(ctx, tenantA, now.Add(-48*time.Hour), now.Add(-24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if past.AlertsFiring != 0 || past.Incidents != 0 || past.NotificationsTotal != 0 {
		t.Fatalf("past window = %+v, want all zero", past)
	}
	// And tenant-scoped.
	other, err := quality.NewService(qs).Noise(ctx, tenantB, from, to)
	if err != nil {
		t.Fatal(err)
	}
	if other.AlertsFiring != 0 {
		t.Fatalf("cross-tenant alerts = %d, want 0", other.AlertsFiring)
	}
}

package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/example/alert-platform/internal/application/quality"
)

// P12-008 acceptance: a seeded timeline rolls up to the expected MTTA/MTTR and
// rates, idempotently, in the quality_daily table.
func TestQualityDailyRollup(t *testing.T) {
	store, pool := newStoreTest(t)
	_ = store
	qs := NewQueryStore(pool)
	ctx := context.Background()
	day := time.Now().UTC().Add(-48 * time.Hour).Truncate(24 * time.Hour)

	// One alert instance with TWO firing transitions in the day (same
	// fingerprint → repeat_rate 0.5) and three notification tasks (one
	// suppressed).
	instID := uuid.NewString()
	if _, err := pool.Exec(ctx, `
		INSERT INTO alert_instances
			(id, tenant_id, source_id, fingerprint, episode_key, name, severity,
			 monitor_state, cluster_id, entity_type, entity_uid, labels,
			 starts_at, last_observed_at, last_transition_at)
		VALUES ($1,$2,$3,'fp-1','ep-1','Daily','critical','firing','c1','pod','uid-1','{}',$4,$4,$4)`,
		instID, tenantA, uuid.NewString(), day.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	for i, at := range []time.Time{day.Add(time.Hour), day.Add(2 * time.Hour)} {
		if _, err := pool.Exec(ctx, `
			INSERT INTO alert_transitions (transition_id, tenant_id, alert_instance_id, from_state, to_state, event_id, transition_at)
			VALUES ($1,$2,$3,NULL,'firing',$4,$5)`,
			uuid.NewString(), tenantA, instID, "ev-"+string(rune('a'+i)), at); err != nil {
			t.Fatal(err)
		}
	}
	for i, status := range []string{"pending", "pending", "suppressed"} {
		if _, err := pool.Exec(ctx, `
			INSERT INTO notification_outbox
				(id, tenant_id, subject_type, alert_instance_id, idempotency_key,
				 channel_id, receiver_id, policy_version, payload, status, created_at)
			VALUES ($1,$2,'alert_instance',$3,$4,$5,'oncall',0,'{}',$6,$7)`,
			uuid.NewString(), tenantA, instID, "idem-"+string(rune('a'+i)), uuid.NewString(), status,
			day.Add(2*time.Hour)); err != nil {
			t.Fatal(err)
		}
	}

	// Incidents: A open (acked day+2h), B closed without ack (closed day+5h),
	// C closed after an ack (created day+2h, ack day+2.5h, closed day+4h).
	inc := func(status string, created time.Time, closedAt *time.Time) string {
		id := uuid.NewString()
		if _, err := pool.Exec(ctx, `
			INSERT INTO incidents (id, tenant_id, correlation_key, title, status, priority, created_at, closed_at)
			VALUES ($1,$2,'ck','t',$3,'warning',$4,$5)`,
			id, tenantA, status, created, closedAt); err != nil {
			t.Fatal(err)
		}
		return id
	}
	closedB := day.Add(5 * time.Hour)
	closedC := day.Add(4 * time.Hour)
	incA := inc("open", day.Add(time.Hour), nil)
	_ = inc("closed", day.Add(3*time.Hour), &closedB)
	incC := inc("closed", day.Add(2*time.Hour), &closedC)
	ack := func(incidentID string, at time.Time) {
		if _, err := pool.Exec(ctx, `
			INSERT INTO audit_logs (id, tenant_id, actor_id, operation, object_type, object_id, details, created_at)
			VALUES ($1,$2,'alice','incident.ack','incident',$3,'{}',$4)`,
			uuid.NewString(), tenantA, incidentID, at); err != nil {
			t.Fatal(err)
		}
	}
	ack(incA, day.Add(2*time.Hour))
	ack(incC, day.Add(150*time.Minute))

	svc := quality.NewDailyService(qs)
	row, err := svc.RollupDay(ctx, tenantA, day)
	if err != nil {
		t.Fatal(err)
	}
	checks := []struct {
		name string
		got  any
		want any
	}{
		{"firing_transitions", row.FiringTransitions, 2},
		{"distinct_fingerprints", row.DistinctFingerprints, 1},
		{"repeat_rate", row.RepeatRate, 0.5},
		{"incidents_created", row.IncidentsCreated, 3},
		{"incidents_acked", row.IncidentsAcked, 2},
		{"unacked_rate", row.UnackedRate, 0.3333},
		{"mtta_seconds", row.MTTASeconds, int64(2700)}, // (3600 + 1800) / 2
		{"mttr_seconds", row.MTTRSeconds, int64(7200)}, // (7200 + 7200) / 2
		{"incidents_closed", row.IncidentsClosed, 2},
		{"notifications_total", row.NotificationsTotal, 3},
		{"notifications_suppressed", row.NotificationsSuppressed, 1},
		{"suppress_rate", row.SuppressRate, 0.3333},
		{"false_positive_rate", row.FalsePositiveRate, 0.5},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Fatalf("%s = %v, want %v", c.name, c.got, c.want)
		}
	}

	// Idempotent re-run: still exactly one row with the same numbers.
	if _, err := svc.RollupDay(ctx, tenantA, day); err != nil {
		t.Fatal(err)
	}
	rows, err := svc.Daily(ctx, tenantA, day, day)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].MTTASeconds != 2700 || rows[0].RepeatRate != 0.5 {
		t.Fatalf("daily rows = %+v", rows)
	}
	// A neighboring day has nothing.
	empty, err := svc.RollupDay(ctx, tenantA, day.Add(-24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if empty.FiringTransitions != 0 || empty.MTTASeconds != 0 {
		t.Fatalf("neighbor day = %+v, want zeros", empty)
	}
	// Scheduler input sees the tenant.
	tenants, err := qs.TenantsWithFiring(ctx, day)
	if err != nil || len(tenants) != 1 || tenants[0] != tenantA {
		t.Fatalf("tenants = %v/%v, want [%s]", tenants, err, tenantA)
	}
}

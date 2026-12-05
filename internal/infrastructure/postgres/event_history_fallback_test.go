package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/example/alert-platform/internal/application/query"
)

// A source that omits occurred_at must still be visible in the history window
// (received_at is the fallback) — otherwise /events/v1 and the policy
// simulator silently lose those events.
func TestListEventsFallsBackToReceivedAt(t *testing.T) {
	_, pool := newStoreTest(t)
	qs := NewQueryStore(pool)
	ctx := context.Background()
	now := time.Now().UTC()

	if _, err := pool.Exec(ctx, `
		INSERT INTO event_history
			(tenant_id, source_id, event_id, transport_id, kind, signal, severity,
			 alert_name, cluster_id, entity_type, entity_uid, labels,
			 occurred_at, received_at)
		VALUES ($1,$2,'ev-no-occurred','tr-no-occurred','stateful','firing','critical',
		        'NoOccurred','c1','pod','uid-1','{}',NULL,$3)`,
		tenantA, uuid.NewString(), now); err != nil {
		t.Fatal(err)
	}
	rows, err := qs.ListEvents(ctx, query.EventFilter{
		TenantID: tenantA, From: now.Add(-time.Minute), To: now.Add(time.Minute), Limit: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].EventID != "ev-no-occurred" {
		t.Fatalf("events = %+v, want the NULL occurred_at row via received_at", rows)
	}
	if !rows[0].OccurredAt.Equal(now) {
		t.Fatalf("occurred_at fallback = %v, want %v", rows[0].OccurredAt, now)
	}
}

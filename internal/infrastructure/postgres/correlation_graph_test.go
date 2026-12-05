package postgres

import (
	"context"
	"strings"
	"testing"
	"time"
)

// P12-001: the entity-UID graph correlates a node alert with a container
// alert on that node through the container_hostname label (host token), even
// though their own L3 identities differ — and the decision is auditable,
// cluster-scoped, and replayable (a second pass is a no-op).
func TestCorrelationGraphHostCooccurrence(t *testing.T) {
	store, pool := newStoreTest(t)
	ctx := context.Background()
	now := time.Now().UTC()

	fire := func(id, rule, cluster, rtype, uid, name string, at time.Time, labels map[string]string) {
		t.Helper()
		ev := canonical(id, at)
		ev.Source.ExternalRuleId = rule
		ev.Resource.ClusterId = cluster
		ev.Resource.ResourceType = rtype
		ev.Resource.ResourceUid = uid
		ev.AlertName = name
		ev.EventKey = "ek-" + id
		ev.Labels = labels
		if _, err := store.ApplyEvent(ctx, ev); err != nil {
			t.Fatalf("fire %s: %v", id, err)
		}
	}

	// Node anomaly (own L3: node/host-1) and a container anomaly on it
	// (own L3: container/cid-1, host reference via container_hostname).
	fire("e-node", "rule-node", "c1", "node", "host-1", "NodeCPU", now.Add(-2*time.Minute), map[string]string{"ns": "demo"})
	fire("e-ctr", "rule-ctr", "c1", "container", "cid-1", "ContainerThrottled", now,
		map[string]string{"container_hostname": "host-1"})
	// Same host name in ANOTHER cluster must never join (cluster is part of
	// every identity key).
	fire("e-far", "rule-far", "c2", "container", "cid-2", "ContainerThrottled", now,
		map[string]string{"container_hostname": "host-1"})

	merged, err := store.CorrelateOnce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if merged != 1 {
		t.Fatalf("merged = %d, want exactly 1 (host uid co-occurrence)", merged)
	}

	// Both instances now share ONE incident.
	var incidents int
	if err := pool.QueryRow(ctx, `
		SELECT count(DISTINCT ia.incident_id)
		FROM incident_alerts ia JOIN alert_instances i ON i.id = ia.alert_instance_id
		WHERE i.entity_uid IN ('host-1','cid-1')`).Scan(&incidents); err != nil {
		t.Fatal(err)
	}
	if incidents != 1 {
		t.Fatalf("distinct incidents = %d, want 1", incidents)
	}

	// Cross-cluster alert stayed solo (no auto_correlated link).
	var farAuto int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM incident_alerts ia JOIN alert_instances i ON i.id = ia.alert_instance_id
		WHERE ia.relation_type='auto_correlated' AND i.entity_uid='cid-2'`).Scan(&farAuto); err != nil {
		t.Fatal(err)
	}
	if farAuto != 0 {
		t.Fatalf("cross-cluster alert was correlated (links=%d)", farAuto)
	}

	// Evidence explains the host edge and is auditable (details->evidence).
	var details string
	if err := pool.QueryRow(ctx, `
		SELECT details::text FROM audit_logs
		WHERE operation='incident.auto_correlate' ORDER BY created_at DESC LIMIT 1`).Scan(&details); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(details, "host:host-1") || !strings.Contains(details, "time_window") {
		t.Fatalf("evidence missing host/time_window token: %s", details)
	}

	// Replay: the same state yields no further merges (deterministic graph,
	// idempotent merge).
	if again, err := store.CorrelateOnce(ctx); err != nil || again != 0 {
		t.Fatalf("second pass merged=%d err=%v, want 0/nil", again, err)
	}
}

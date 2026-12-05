package postgres

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/example/alert-platform/internal/application/correlation"
	"github.com/example/alert-platform/internal/application/policymgmt"
)

// P12-002 acceptance: a DeepFlow topology edge correlates two DISTINCT entity
// UIDs, the decision row carries the network evidence, and the merge stays
// manually reversible (unlink restores the original incident).
func TestNetworkEdgeCorrelationAndUnlink(t *testing.T) {
	store, pool := newStoreTest(t)
	incStore := NewIncidentStore(pool)
	ps := NewPolicyStore(pool)
	ctx := context.Background()
	now := time.Now().UTC()

	// Default channel so the firing alerts enqueue deterministically.
	channel := &policymgmt.Channel{Name: "default", Type: "webhook", WebhookURL: "http://127.0.0.1:19997/hook", IsDefault: true}
	if err := ps.CreateChannel(ctx, tenantA, "alice", channel); err != nil {
		t.Fatal(err)
	}
	fire := func(id, uid string, at time.Time) {
		t.Helper()
		ev := canonical(id, at)
		ev.Resource.ResourceUid = uid
		ev.Source.ExternalRuleId = "rule-" + id
		ev.AlertName = "Net" + id
		ev.EventKey = "ek-" + id
		ev.Labels = map[string]string{"ns": "demo"}
		if _, err := store.ApplyEvent(ctx, ev); err != nil {
			t.Fatalf("fire %s: %v", id, err)
		}
	}
	fire("n1", "uid-a", now.Add(-10*time.Minute))
	fire("n2", "uid-b", now.Add(-9*time.Minute))

	// Without topology evidence the two identities do not correlate.
	if merged, err := store.CorrelateOnce(ctx); err != nil || merged != 0 {
		t.Fatalf("pre-edge correlate merged=%d err=%v, want 0", merged, err)
	}

	edges := []correlation.NetworkEdge{{
		ClusterID: "c1", SrcUID: "uid-a", DstUID: "uid-b",
		Relation: "calls", Protocol: "TCP", LastSeen: now,
	}}
	if err := store.UpsertNetworkRelations(ctx, tenantA, edges); err != nil {
		t.Fatalf("upsert edges: %v", err)
	}
	// Idempotent upsert keeps one row.
	if err := store.UpsertNetworkRelations(ctx, tenantA, edges); err != nil {
		t.Fatal(err)
	}
	var edgeRows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM network_relations WHERE tenant_id=$1`, tenantA).Scan(&edgeRows); err != nil {
		t.Fatal(err)
	}
	if edgeRows != 1 {
		t.Fatalf("network_relations rows = %d, want 1", edgeRows)
	}

	merged, err := store.CorrelateOnce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if merged != 1 {
		t.Fatalf("correlate merged=%d, want 1 (topology edge)", merged)
	}

	// The decision carries the network evidence and the original incident.
	var anchorIncident, original, evidence string
	if err := pool.QueryRow(ctx, `
		SELECT incident_id::text, COALESCE(original_incident_id::text,''), evidence::text
		FROM correlation_decisions WHERE decision='merged' LIMIT 1`).Scan(&anchorIncident, &original, &evidence); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(evidence, "network_edge") || !strings.Contains(evidence, "calls:uid-a->uid-b(TCP)") {
		t.Fatalf("decision evidence = %s, want the topology edge", evidence)
	}
	if original == "" {
		t.Fatal("original_incident_id empty — unlink could not restore")
	}

	// Manual split restores the alert to its original incident.
	var movedInstance string
	if err := pool.QueryRow(ctx, `
		SELECT alert_instance_id::text FROM correlation_decisions WHERE decision='merged' LIMIT 1`).Scan(&movedInstance); err != nil {
		t.Fatal(err)
	}
	if err := incStore.UnlinkAlert(ctx, tenantA, anchorIncident, movedInstance, "alice", "network edge was misleading"); err != nil {
		t.Fatalf("unlink: %v", err)
	}
	var restored string
	if err := pool.QueryRow(ctx, `
		SELECT relation_type FROM incident_alerts WHERE incident_id=$1 AND alert_instance_id=$2`,
		original, movedInstance).Scan(&restored); err != nil {
		t.Fatalf("restored link: %v", err)
	}
	if restored != "derived_1to1" {
		t.Fatalf("restored relation = %s", restored)
	}
	// And the split pair is never auto-merged again.
	if again, err := store.CorrelateOnce(ctx); err != nil || again != 0 {
		t.Fatalf("post-split correlate merged=%d err=%v, want 0", again, err)
	}
}

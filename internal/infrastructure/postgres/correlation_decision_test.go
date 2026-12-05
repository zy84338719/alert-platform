package postgres

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/example/alert-platform/internal/application/incident"
)

// P12-003: an auto merge persists a first-class decision row (evidence edges,
// rule version, the alert's original incident); the detail view exposes it;
// splitting the link restores the alert to its original incident, reopens the
// auto-closed shell, records who split it and why — and the graph must never
// auto-re-merge the pair afterwards (human intent wins).
func TestCorrelationDecisionAndSplitRestore(t *testing.T) {
	store, pool := newStoreTest(t)
	incStore := NewIncidentStore(pool)
	ctx := context.Background()
	now := time.Now().UTC()

	fire := func(id, rule, rtype, uid, name string, at time.Time, labels map[string]string) {
		t.Helper()
		ev := canonical(id, at)
		ev.Source.ExternalRuleId = rule
		ev.Resource.ResourceType = rtype
		ev.Resource.ResourceUid = uid
		ev.AlertName = name
		ev.EventKey = "ek-" + id
		ev.Labels = labels
		if _, err := store.ApplyEvent(ctx, ev); err != nil {
			t.Fatalf("fire %s: %v", id, err)
		}
	}
	fire("e-node", "rule-node", "node", "host-1", "NodeCPU", now.Add(-2*time.Minute), map[string]string{"ns": "demo"})
	fire("e-ctr", "rule-ctr", "container", "cid-1", "ContainerThrottled", now,
		map[string]string{"container_hostname": "host-1"})
	fire("e-pod", "rule-pod", "pod", "pod-2", "PodCrash", now, nil) // unrelated for the graph

	if merged, err := store.CorrelateOnce(ctx); err != nil || merged != 1 {
		t.Fatalf("correlate merged=%d err=%v, want 1/nil (node+container only)", merged, err)
	}

	instanceID := func(uid string) string {
		t.Helper()
		var id string
		if err := pool.QueryRow(ctx, `
			SELECT id::text FROM alert_instances WHERE tenant_id=$1 AND entity_uid=$2`,
			tenantA, uid).Scan(&id); err != nil {
			t.Fatalf("instance %s: %v", uid, err)
		}
		return id
	}
	ctrInstance := instanceID("cid-1")
	var anchorIncident string
	if err := pool.QueryRow(ctx, `
		SELECT i.id::text FROM incidents i JOIN incident_alerts ia ON ia.incident_id=i.id
		WHERE ia.alert_instance_id=$1`, instanceID("host-1")).Scan(&anchorIncident); err != nil {
		t.Fatal(err)
	}

	// 1) The decision row exists and explains the merge.
	var decIncident, decInstance, original, ruleVersion, evidence, decision string
	if err := pool.QueryRow(ctx, `
		SELECT incident_id::text, alert_instance_id::text, COALESCE(original_incident_id::text,''),
		       rule_version, evidence::text, decision
		FROM correlation_decisions`).Scan(&decIncident, &decInstance, &original, &ruleVersion, &evidence, &decision); err != nil {
		t.Fatal(err)
	}
	if decIncident != anchorIncident || decInstance != ctrInstance {
		t.Fatalf("decision = %s/%s, want %s/%s", decIncident, decInstance, anchorIncident, ctrInstance)
	}
	if decision != "merged" || ruleVersion != "p12-001/v1" {
		t.Fatalf("decision=%s rule=%s, want merged/p12-001/v1", decision, ruleVersion)
	}
	if !strings.Contains(evidence, "host:host-1") || !strings.Contains(evidence, "time_window") {
		t.Fatalf("evidence missing graph tokens: %s", evidence)
	}
	if original == "" {
		t.Fatal("original_incident_id is empty — the split could not restore")
	}
	var origStatus, origReason string
	if err := pool.QueryRow(ctx, `
		SELECT status, COALESCE(close_reason,'') FROM incidents WHERE id=$1`, original).Scan(&origStatus, &origReason); err != nil {
		t.Fatal(err)
	}
	if origStatus != "closed" || origReason != "auto_merged" {
		t.Fatalf("original incident = %s/%s, want closed/auto_merged", origStatus, origReason)
	}

	// 2) The workbench detail exposes the decision provenance.
	d, err := incStore.GetDetail(ctx, tenantA, anchorIncident)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, la := range d.LinkedAlerts {
		if la.InstanceID != ctrInstance || la.RelationType != "auto_correlated" {
			continue
		}
		found = true
		if la.RuleVersion != "p12-001/v1" || la.DecidedBy != "system" || la.DecidedAt == nil {
			t.Fatalf("detail decision = %+v, want rule p12-001/v1, decided_by system", la)
		}
		if !strings.Contains(strings.Join(la.Evidence, "|"), "host:host-1") {
			t.Fatalf("detail evidence = %v, want host token", la.Evidence)
		}
	}
	if !found {
		t.Fatal("auto link missing from detail")
	}

	var verBefore int64
	if err := pool.QueryRow(ctx, `SELECT version FROM incidents WHERE id=$1`, anchorIncident).Scan(&verBefore); err != nil {
		t.Fatal(err)
	}

	// 3) Split: unlink the auto link with an operator reason.
	if err := incStore.UnlinkAlert(ctx, tenantA, anchorIncident, ctrInstance, "alice", "false positive"); err != nil {
		t.Fatalf("unlink: %v", err)
	}
	var restoredRelation string
	if err := pool.QueryRow(ctx, `
		SELECT relation_type FROM incident_alerts WHERE incident_id=$1 AND alert_instance_id=$2`,
		original, ctrInstance).Scan(&restoredRelation); err != nil {
		t.Fatalf("restored link: %v", err)
	}
	if restoredRelation != "derived_1to1" {
		t.Fatalf("restored relation = %s, want derived_1to1", restoredRelation)
	}
	if err := pool.QueryRow(ctx, `
		SELECT status, COALESCE(close_reason,'') FROM incidents WHERE id=$1`, original).Scan(&origStatus, &origReason); err != nil {
		t.Fatal(err)
	}
	if origStatus != "open" || origReason != "" {
		t.Fatalf("original incident after split = %s/%s, want open/''", origStatus, origReason)
	}
	var decisionState, resolvedBy, resolveReason string
	if err := pool.QueryRow(ctx, `
		SELECT decision, COALESCE(resolved_by,''), COALESCE(resolve_reason,'')
		FROM correlation_decisions WHERE incident_id=$1 AND alert_instance_id=$2`,
		anchorIncident, ctrInstance).Scan(&decisionState, &resolvedBy, &resolveReason); err != nil {
		t.Fatal(err)
	}
	if decisionState != "unlinked" || resolvedBy != "alice" || resolveReason != "false positive" {
		t.Fatalf("decision after split = %s/%s/%s", decisionState, resolvedBy, resolveReason)
	}
	var auditDetails string
	if err := pool.QueryRow(ctx, `
		SELECT details::text FROM audit_logs WHERE operation='incident.unlink_alert'
		ORDER BY created_at DESC LIMIT 1`).Scan(&auditDetails); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(auditDetails, "false positive") || !strings.Contains(auditDetails, original) {
		t.Fatalf("audit missing reason/restored incident: %s", auditDetails)
	}
	var verAfter int64
	if err := pool.QueryRow(ctx, `SELECT version FROM incidents WHERE id=$1`, anchorIncident).Scan(&verAfter); err != nil {
		t.Fatal(err)
	}
	if verAfter != verBefore+1 {
		t.Fatalf("anchor version = %d, want %d", verAfter, verBefore+1)
	}

	// 4) The alert's own self link is not removable.
	if err := incStore.UnlinkAlert(ctx, tenantA, original, ctrInstance, "alice", ""); !errors.Is(err, incident.ErrNotFound) {
		t.Fatalf("unlink derived = %v, want ErrNotFound", err)
	}

	// 5) The next correlation pass must NOT re-merge the split pair.
	if again, err := store.CorrelateOnce(ctx); err != nil || again != 0 {
		t.Fatalf("post-split correlate merged=%d err=%v, want 0/nil (human split suppresses)", again, err)
	}
	var autoLinks int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM incident_alerts
		WHERE incident_id=$1 AND alert_instance_id=$2 AND relation_type='auto_correlated'`,
		anchorIncident, ctrInstance).Scan(&autoLinks); err != nil {
		t.Fatal(err)
	}
	if autoLinks != 0 {
		t.Fatalf("auto link resurrected after split (count=%d)", autoLinks)
	}
}

// P12-003: manual links carry the operator + reason in the decision ledger,
// unlink records the split, and relinking afterwards is allowed (history kept).
func TestManualLinkDecisionAndUnlink(t *testing.T) {
	store, pool := newStoreTest(t)
	incStore := NewIncidentStore(pool)
	ctx := context.Background()
	now := time.Now().UTC()

	fire := func(id, rule, uid string, at time.Time) {
		t.Helper()
		ev := canonical(id, at)
		ev.Source.ExternalRuleId = rule
		ev.Resource.ResourceType = "pod"
		ev.Resource.ResourceUid = uid
		ev.AlertName = "PodCrash"
		ev.EventKey = "ek-" + id
		if _, err := store.ApplyEvent(ctx, ev); err != nil {
			t.Fatalf("fire %s: %v", id, err)
		}
	}
	fire("e-a", "rule-a", "pod-a", now.Add(-time.Minute))
	fire("e-b", "rule-b", "pod-b", now)

	// Different identities: no auto correlation.
	if merged, err := store.CorrelateOnce(ctx); err != nil || merged != 0 {
		t.Fatalf("correlate merged=%d err=%v, want 0", merged, err)
	}
	instanceID := func(uid string) string {
		var id string
		if err := pool.QueryRow(ctx, `SELECT id::text FROM alert_instances WHERE tenant_id=$1 AND entity_uid=$2`, tenantA, uid).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	podB := instanceID("pod-b")
	var anchorIncident string
	var version int64
	if err := pool.QueryRow(ctx, `
		SELECT i.id::text, i.version FROM incidents i JOIN incident_alerts ia ON ia.incident_id=i.id
		WHERE ia.alert_instance_id=$1`, instanceID("pod-a")).Scan(&anchorIncident, &version); err != nil {
		t.Fatal(err)
	}

	v, err := incStore.LinkAlert(ctx, tenantA, anchorIncident, podB, "bob", "operator notice", version)
	if err != nil || v != version+1 {
		t.Fatalf("link = %d/%v, want %d", v, err, version+1)
	}
	var relType, ruleVersion, decidedBy, reason string
	if err := pool.QueryRow(ctx, `
		SELECT relation_type, rule_version, decided_by, reason FROM correlation_decisions
		WHERE incident_id=$1 AND alert_instance_id=$2 AND decision='merged'`,
		anchorIncident, podB).Scan(&relType, &ruleVersion, &decidedBy, &reason); err != nil {
		t.Fatal(err)
	}
	if relType != "manual" || ruleVersion != "manual/v1" || decidedBy != "bob" || reason != "operator notice" {
		t.Fatalf("manual decision = %s/%s/%s/%s", relType, ruleVersion, decidedBy, reason)
	}

	if err := incStore.UnlinkAlert(ctx, tenantA, anchorIncident, podB, "bob", "wrong link"); err != nil {
		t.Fatalf("unlink manual: %v", err)
	}
	var state, resolveReason string
	if err := pool.QueryRow(ctx, `
		SELECT decision, COALESCE(resolve_reason,'') FROM correlation_decisions
		WHERE incident_id=$1 AND alert_instance_id=$2 AND relation_type='manual'`,
		anchorIncident, podB).Scan(&state, &resolveReason); err != nil {
		t.Fatal(err)
	}
	if state != "unlinked" || resolveReason != "wrong link" {
		t.Fatalf("manual decision after unlink = %s/%s", state, resolveReason)
	}
	// The alert's own incident is untouched by a manual link/unlink cycle.
	var ownLinks int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM incident_alerts WHERE alert_instance_id=$1 AND relation_type='derived_1to1'`,
		podB).Scan(&ownLinks); err != nil {
		t.Fatal(err)
	}
	if ownLinks != 1 {
		t.Fatalf("own derived link count = %d, want 1", ownLinks)
	}
	// Relinking after a split is allowed and keeps the history row.
	if _, err := incStore.LinkAlert(ctx, tenantA, anchorIncident, podB, "bob", "relink", v+1); err != nil {
		t.Fatalf("relink: %v", err)
	}
	var rows int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM correlation_decisions WHERE incident_id=$1 AND alert_instance_id=$2`,
		anchorIncident, podB).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 2 {
		t.Fatalf("decision history rows = %d, want 2 (unlinked + merged)", rows)
	}
}

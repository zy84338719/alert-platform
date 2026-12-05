package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/example/alert-platform/internal/application/policymgmt"
)

// P12-004: every policy mutation appends a revision row — post-change snapshot,
// field-level diff and the actor — with a per-object version sequence; channel
// secrets are redacted in the ledger.
func TestPolicyRevisions(t *testing.T) {
	_, pool := newStoreTest(t)
	ps := NewPolicyStore(pool)
	ctx := context.Background()
	now := time.Now().UTC()

	getRevisions := func(objectType, objectID string) []map[string]any {
		t.Helper()
		rows, err := ps.PolicyRevisions(ctx, tenantA, objectType, objectID, 10)
		if err != nil {
			t.Fatalf("revisions %s: %v", objectType, err)
		}
		return rows
	}
	field := func(m map[string]any, key string) any {
		t.Helper()
		v, ok := m[key]
		if !ok {
			t.Fatalf("missing field %q in %+v", key, m)
		}
		return v
	}
	diffField := func(rev map[string]any, fieldName string) map[string]any {
		t.Helper()
		diff, ok := rev["diff"].(map[string]any)
		if !ok {
			t.Fatalf("revision without diff object: %+v", rev)
		}
		change, ok := diff[fieldName].(map[string]any)
		if !ok {
			t.Fatalf("diff missing %q: %+v", fieldName, diff)
		}
		return change
	}

	// --- route: create by alice, disable by bob ---
	route := &policymgmt.Route{
		TenantID: tenantA,
		Priority: 10,
		Matchers: []policymgmt.Matcher{{Name: "severity", Op: "EQ", Value: "critical"}},
		Receivers: []policymgmt.RouteReceiver{
			{ChannelID: "cccc0000-0000-0000-0000-0000000000c1", ReceiverID: "default"},
		},
	}
	if err := ps.CreateRoute(ctx, "alice", route); err != nil {
		t.Fatal(err)
	}
	if _, err := ps.SetRouteEnabled(ctx, tenantA, route.PolicyID, false, route.Version, "bob"); err != nil {
		t.Fatal(err)
	}
	// A no-op toggle must not append a revision.
	if _, err := ps.SetRouteEnabled(ctx, tenantA, route.PolicyID, false, route.Version, "bob"); err != nil {
		t.Fatal(err)
	}
	revs := getRevisions("route", route.PolicyID)
	if len(revs) != 2 {
		t.Fatalf("route revisions = %d, want 2 (create + disable; no-op skipped)", len(revs))
	}
	if v := field(revs[0], "version"); v != int64(2) {
		t.Fatalf("newest revision version = %v, want 2", v)
	}
	if field(revs[0], "action") != "disable" || field(revs[0], "actor") != "bob" {
		t.Fatalf("disable revision = %+v", revs[0])
	}
	if change := diffField(revs[0], "enabled"); change["from"] != true || change["to"] != false {
		t.Fatalf("enabled diff = %+v, want true→false", change)
	}
	if field(revs[1], "action") != "create" || field(revs[1], "actor") != "alice" {
		t.Fatalf("create revision = %+v", revs[1])
	}
	snap, ok := revs[1]["snapshot"].(map[string]any)
	if !ok || field(snap, "priority") != float64(10) {
		t.Fatalf("create snapshot = %+v, want priority 10", revs[1]["snapshot"])
	}

	// --- silence: create by alice, revoke by carol ---
	silence := &policymgmt.Silence{
		TenantID: tenantA,
		Matchers: []policymgmt.Matcher{{Name: "ns", Op: "EQ", Value: "prod"}},
		StartsAt: now.Add(-time.Minute), EndsAt: now.Add(time.Hour),
		CreatedBy: "alice", Reason: "maintenance",
	}
	if err := ps.CreateSilence(ctx, tenantA, "alice", silence); err != nil {
		t.Fatal(err)
	}
	revoked, err := ps.RevokeSilence(ctx, tenantA, silence.SilenceID, "carol")
	if err != nil {
		t.Fatal(err)
	}
	if revoked.Version != 2 {
		t.Fatalf("revoked silence version = %d, want 2", revoked.Version)
	}
	srevs := getRevisions("silence", silence.SilenceID)
	if len(srevs) != 2 || field(srevs[0], "action") != "revoke" || field(srevs[0], "actor") != "carol" {
		t.Fatalf("silence revisions = %+v, want revoke by carol first", srevs)
	}
	if change := diffField(srevs[0], "ends_at"); change["from"] == nil || change["to"] == nil {
		t.Fatalf("ends_at diff = %+v, want from/to", change)
	}

	// --- channel: create by dave (secret redacted), disable by dave ---
	channel := &policymgmt.Channel{
		Name: "hook", Type: "webhook",
		WebhookURL: "http://127.0.0.1:19999/hook", Secret: "s3cr3t-value",
	}
	if err := ps.CreateChannel(ctx, tenantA, "dave", channel); err != nil {
		t.Fatal(err)
	}
	if _, err := ps.SetChannelEnabled(ctx, tenantA, channel.ChannelID, false, "dave"); err != nil {
		t.Fatal(err)
	}
	crevs := getRevisions("channel", channel.ChannelID)
	if len(crevs) != 2 {
		t.Fatalf("channel revisions = %d, want 2", len(crevs))
	}
	if change := diffField(crevs[0], "enabled"); change["from"] != true || change["to"] != false {
		t.Fatalf("channel enabled diff = %+v", change)
	}
	csnap, ok := crevs[1]["snapshot"].(map[string]any)
	if !ok {
		t.Fatalf("channel create snapshot missing: %+v", crevs[1])
	}
	if csnap["secret"] != "[set]" {
		t.Fatalf("channel secret snapshot = %v, want [set]", csnap["secret"])
	}
	// The ledger must never contain the plaintext secret.
	var leaked int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM policy_revisions WHERE snapshot::text LIKE '%s3cr3t-value%'`).Scan(&leaked); err != nil {
		t.Fatal(err)
	}
	if leaked != 0 {
		t.Fatalf("plaintext secret leaked into %d revision rows", leaked)
	}

	// Revision reads are tenant-scoped.
	other, err := ps.PolicyRevisions(ctx, tenantB, "route", route.PolicyID, 10)
	if err != nil || len(other) != 0 {
		t.Fatalf("cross-tenant revisions = %d/%v, want 0", len(other), err)
	}
}

package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/example/alert-platform/internal/application/policycheck"
	"github.com/example/alert-platform/internal/application/policymgmt"
)

// P12-006: the linter runs over real rows — including ones that bypassed the
// write-path validation (direct SQL) — and locates every issue to its object.
func TestPolicyCheckLocatesIssues(t *testing.T) {
	_, pool := newStoreTest(t)
	ps := NewPolicyStore(pool)
	ctx := context.Background()
	now := time.Now().UTC()

	// Enabled channel + disabled channel.
	enabled := &policymgmt.Channel{Name: "ok", Type: "webhook", WebhookURL: "http://127.0.0.1:19992/a"}
	if err := ps.CreateChannel(ctx, tenantA, "alice", enabled); err != nil {
		t.Fatal(err)
	}
	disabled := &policymgmt.Channel{Name: "off", Type: "webhook", WebhookURL: "http://127.0.0.1:19992/b"}
	if err := ps.CreateChannel(ctx, tenantA, "alice", disabled); err != nil {
		t.Fatal(err)
	}
	if _, err := ps.SetChannelEnabled(ctx, tenantA, disabled.ChannelID, false, "alice"); err != nil {
		t.Fatal(err)
	}

	m := func(name, op, value string) policymgmt.Matcher {
		return policymgmt.Matcher{Name: name, Op: op, Value: value}
	}
	okRoute := &policymgmt.Route{
		TenantID: tenantA, Priority: 10,
		Matchers:  []policymgmt.Matcher{m("severity", "EQ", "critical")},
		Receivers: []policymgmt.RouteReceiver{{ChannelID: enabled.ChannelID, ReceiverID: "oncall"}},
	}
	if err := ps.CreateRoute(ctx, "alice", okRoute); err != nil {
		t.Fatal(err)
	}
	missingChRoute := &policymgmt.Route{
		TenantID: tenantA, Priority: 20,
		Matchers:  []policymgmt.Matcher{m("ns", "EQ", "prod")},
		Receivers: []policymgmt.RouteReceiver{{ChannelID: "99999999-9999-9999-9999-999999999999", ReceiverID: "x"}},
	}
	if err := ps.CreateRoute(ctx, "alice", missingChRoute); err != nil {
		t.Fatal(err)
	}
	disabledChRoute := &policymgmt.Route{
		TenantID: tenantA, Priority: 30,
		Matchers:  []policymgmt.Matcher{m("cluster", "EQ", "c9")},
		Receivers: []policymgmt.RouteReceiver{{ChannelID: disabled.ChannelID, ReceiverID: "y"}},
	}
	if err := ps.CreateRoute(ctx, "alice", disabledChRoute); err != nil {
		t.Fatal(err)
	}
	dupRoute := &policymgmt.Route{
		TenantID: tenantA, Priority: 40,
		Matchers:  []policymgmt.Matcher{m("severity", "EQ", "critical")}, // same as okRoute
		Receivers: []policymgmt.RouteReceiver{{ChannelID: enabled.ChannelID, ReceiverID: "backup"}},
	}
	if err := ps.CreateRoute(ctx, "alice", dupRoute); err != nil {
		t.Fatal(err)
	}
	// Direct-SQL route with an invalid matcher op (write path would reject it).
	if _, err := pool.Exec(ctx, `
		INSERT INTO policy_versions (id, tenant_id, version, policy_type, spec, enabled)
		VALUES (gen_random_uuid(), $1, 999, 'route',
		        '{"priority":50,"matchers":[{"name":"ns","operation":"BOGUS","value":"x"}],"receivers":[]}', true)`,
		tenantA); err != nil {
		t.Fatal(err)
	}

	overlap := &policymgmt.Silence{
		TenantID: tenantA, Matchers: []policymgmt.Matcher{m("severity", "EQ", "critical")},
		StartsAt: now.Add(-time.Hour), EndsAt: now.Add(time.Hour), CreatedBy: "alice", Reason: "maint",
	}
	if err := ps.CreateSilence(ctx, tenantA, "alice", overlap); err != nil {
		t.Fatal(err)
	}
	long := &policymgmt.Silence{
		TenantID: tenantA, Matchers: []policymgmt.Matcher{m("ns", "EQ", "other")},
		StartsAt: now.Add(-time.Hour), EndsAt: now.Add(48 * time.Hour), CreatedBy: "alice", Reason: "long",
	}
	if err := ps.CreateSilence(ctx, tenantA, "alice", long); err != nil {
		t.Fatal(err)
	}
	// Expired silence via direct SQL (the service rejects past windows).
	if _, err := pool.Exec(ctx, `
		INSERT INTO silences (id, tenant_id, matchers, starts_at, ends_at, created_by, reason)
		VALUES (gen_random_uuid(), $1, '[{"name":"severity","operation":"EQ","value":"critical"}]',
		        now() - interval '2 hours', now() - interval '1 hour', 'alice', 'expired')`,
		tenantA); err != nil {
		t.Fatal(err)
	}

	report, err := policycheck.NewService(ps).Validate(ctx, tenantA)
	if err != nil {
		t.Fatal(err)
	}
	if report.Checked.Routes != 5 || report.Checked.Silences != 3 || report.Checked.Channels != 2 {
		t.Fatalf("checked = %+v, want 5/3/2", report.Checked)
	}
	has := func(code, objectID string) bool {
		for _, is := range report.Issues {
			if is.Code == code && is.ObjectID == objectID {
				return true
			}
		}
		return false
	}
	if !has("missing_channel", missingChRoute.PolicyID) {
		t.Fatalf("missing_channel not located: %+v", report.Issues)
	}
	if !has("disabled_channel", disabledChRoute.PolicyID) {
		t.Fatalf("disabled_channel not located: %+v", report.Issues)
	}
	if !has("duplicate_route", dupRoute.PolicyID) {
		t.Fatalf("duplicate_route not located: %+v", report.Issues)
	}
	var invalidMatcher int
	for _, is := range report.Issues {
		if is.Code == "invalid_matcher" && is.ObjectType == "route" {
			invalidMatcher++
		}
	}
	if invalidMatcher != 1 {
		t.Fatalf("invalid_matcher route issues = %d, want 1 (direct-SQL row)", invalidMatcher)
	}
	overlaps := 0
	for _, is := range report.Issues {
		if is.Code == "silence_route_overlap" && is.ObjectID == overlap.SilenceID {
			overlaps++
			if is.RelatedID != okRoute.PolicyID && is.RelatedID != dupRoute.PolicyID {
				t.Fatalf("overlap related to unexpected route %s", is.RelatedID)
			}
		}
		if is.Code == "long_silence" && is.ObjectID != long.SilenceID {
			t.Fatalf("long_silence on unexpected object %s", is.ObjectID)
		}
	}
	if overlaps != 2 {
		t.Fatalf("silence overlaps = %d, want 2 (both critical routes)", overlaps)
	}
}

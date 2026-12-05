package policycheck

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/example/alert-platform/internal/application/policymgmt"
)

type fakeReader struct {
	routes   []*policymgmt.Route
	silences []*policymgmt.Silence
	channels []*policymgmt.Channel
	err      error
}

func (f *fakeReader) ListRoutes(context.Context, string) ([]*policymgmt.Route, error) {
	return f.routes, f.err
}
func (f *fakeReader) ListSilences(context.Context, string, bool) ([]*policymgmt.Silence, error) {
	return f.silences, f.err
}
func (f *fakeReader) ListChannels(context.Context, string) ([]*policymgmt.Channel, error) {
	return f.channels, f.err
}

func m(name, op, value string) policymgmt.Matcher {
	return policymgmt.Matcher{Name: name, Op: op, Value: value}
}

func TestMatcherOverlapTable(t *testing.T) {
	cases := []struct {
		name string
		a, b []policymgmt.Matcher
		want []string
	}{
		{"eq equal", []policymgmt.Matcher{m("severity", "EQ", "critical")}, []policymgmt.Matcher{m("severity", "EQ", "critical")}, []string{"severity"}},
		{"eq different", []policymgmt.Matcher{m("severity", "EQ", "critical")}, []policymgmt.Matcher{m("severity", "EQ", "warning")}, nil},
		{"eq vs regex hit", []policymgmt.Matcher{m("severity", "EQ", "critical")}, []policymgmt.Matcher{m("severity", "REGEX_IN", "crit.*")}, []string{"severity"}},
		{"eq vs regex miss", []policymgmt.Matcher{m("severity", "EQ", "critical")}, []policymgmt.Matcher{m("severity", "REGEX_IN", "^warn")}, nil},
		{"eq vs not-in", []policymgmt.Matcher{m("ns", "EQ", "prod")}, []policymgmt.Matcher{m("ns", "REGEX_NOT_IN", "^dev-")}, []string{"ns"}},
		{"eq vs not-in excluded", []policymgmt.Matcher{m("ns", "EQ", "prod")}, []policymgmt.Matcher{m("ns", "REGEX_NOT_IN", "^prod$")}, nil},
		{"neq vs eq", []policymgmt.Matcher{m("ns", "NEQ", "prod")}, []policymgmt.Matcher{m("ns", "EQ", "dev")}, []string{"ns"}},
		{"neq vs eq excluded", []policymgmt.Matcher{m("ns", "NEQ", "prod")}, []policymgmt.Matcher{m("ns", "EQ", "prod")}, nil},
		{"disjoint names", []policymgmt.Matcher{m("ns", "EQ", "prod")}, []policymgmt.Matcher{m("cluster", "EQ", "c1")}, nil},
		{"regex vs regex conservative", []policymgmt.Matcher{m("x", "REGEX_IN", "^a")}, []policymgmt.Matcher{m("x", "REGEX_IN", "^b")}, []string{"x"}},
	}
	for _, tc := range cases {
		if got := MatcherOverlap(tc.a, tc.b); !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%s: overlap = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestValidateFindsLocatedIssues(t *testing.T) {
	now := time.Now()
	routeOK := &policymgmt.Route{
		PolicyID: "route-ok", Priority: 10,
		Matchers:  []policymgmt.Matcher{m("severity", "EQ", "critical")},
		Receivers: []policymgmt.RouteReceiver{{ChannelID: "ch-enabled", ReceiverID: "oncall"}},
	}
	routeMissing := &policymgmt.Route{
		PolicyID: "route-missing-ch",
		Matchers: []policymgmt.Matcher{m("ns", "EQ", "prod")},
		Receivers: []policymgmt.RouteReceiver{
			{ChannelID: "ch-missing", ReceiverID: "x"},
		},
	}
	routeDisabled := &policymgmt.Route{
		PolicyID: "route-disabled-ch",
		Matchers: []policymgmt.Matcher{m("cluster", "EQ", "c9")},
		Receivers: []policymgmt.RouteReceiver{
			{ChannelID: "ch-disabled", ReceiverID: "y"},
		},
	}
	routeDup := &policymgmt.Route{
		PolicyID: "route-duplicate",
		Matchers: []policymgmt.Matcher{m("severity", "EQ", "critical")}, // same set as route-ok
	}
	routeBadMatcher := &policymgmt.Route{
		PolicyID: "route-bad-matcher",
		Matchers: []policymgmt.Matcher{m("ns", "SOMETHING", "x")},
	}
	overlapSilence := &policymgmt.Silence{
		SilenceID: "sil-overlap",
		Matchers:  []policymgmt.Matcher{m("severity", "EQ", "critical")},
		StartsAt:  now.Add(-time.Hour), EndsAt: now.Add(time.Hour),
	}
	longSilence := &policymgmt.Silence{
		SilenceID: "sil-long",
		Matchers:  []policymgmt.Matcher{m("ns", "EQ", "other")},
		StartsAt:  now.Add(-time.Hour), EndsAt: now.Add(48 * time.Hour),
	}
	expiredSilence := &policymgmt.Silence{
		SilenceID: "sil-expired",
		Matchers:  []policymgmt.Matcher{m("severity", "EQ", "critical")},
		StartsAt:  now.Add(-2 * time.Hour), EndsAt: now.Add(-time.Hour),
	}
	reader := &fakeReader{
		routes:   []*policymgmt.Route{routeOK, routeMissing, routeDisabled, routeDup, routeBadMatcher},
		silences: []*policymgmt.Silence{overlapSilence, longSilence, expiredSilence},
		channels: []*policymgmt.Channel{
			{ChannelID: "ch-enabled", Enabled: true},
			{ChannelID: "ch-disabled", Enabled: false},
		},
	}
	report, err := NewService(reader).Validate(context.Background(), "t1")
	if err != nil {
		t.Fatal(err)
	}
	if report.Checked.Routes != 5 || report.Checked.Silences != 3 || report.Checked.Channels != 2 {
		t.Fatalf("checked = %+v", report.Checked)
	}
	find := func(code, objectID string) []Issue {
		var out []Issue
		for _, is := range report.Issues {
			if is.Code == code && is.ObjectID == objectID {
				out = append(out, is)
			}
		}
		return out
	}
	if got := find("missing_channel", "route-missing-ch"); len(got) != 1 || got[0].Severity != SeverityError || got[0].RelatedID != "ch-missing" {
		t.Fatalf("missing_channel = %+v", got)
	}
	if got := find("disabled_channel", "route-disabled-ch"); len(got) != 1 || got[0].Severity != SeverityWarning {
		t.Fatalf("disabled_channel = %+v", got)
	}
	if got := find("duplicate_route", "route-duplicate"); len(got) != 1 || got[0].RelatedID != "route-ok" {
		t.Fatalf("duplicate_route = %+v", got)
	}
	if got := find("invalid_matcher", "route-bad-matcher"); len(got) != 1 || got[0].Severity != SeverityError {
		t.Fatalf("invalid_matcher = %+v", got)
	}
	overlaps := find("silence_route_overlap", "sil-overlap")
	// route-ok AND route-duplicate share the matcher set, so two overlaps.
	if len(overlaps) != 2 {
		t.Fatalf("silence_route_overlap = %+v, want 2 (both critical routes)", overlaps)
	}
	for _, is := range overlaps {
		if is.RelatedType != "route" || is.RelatedID == "" || !strings.Contains(is.Message, "severity") {
			t.Fatalf("overlap issue not located: %+v", is)
		}
	}
	if got := find("long_silence", "sil-long"); len(got) != 1 {
		t.Fatalf("long_silence = %+v", got)
	}
	// The expired silence must not produce overlap warnings.
	for _, is := range report.Issues {
		if is.ObjectID == "sil-expired" {
			t.Fatalf("expired silence produced %+v", is)
		}
	}
	if report.Errors != 2 || report.Warnings != 1+1+2+1 {
		t.Fatalf("errors/warnings = %d/%d, want 2/5: %+v", report.Errors, report.Warnings, report.Issues)
	}
	if report.Issues[0].Severity != SeverityError {
		t.Fatalf("first issue = %+v, want errors first", report.Issues[0])
	}
}

func TestValidatePropagatesReaderError(t *testing.T) {
	reader := &fakeReader{err: assertErr{}}
	if _, err := NewService(reader).Validate(context.Background(), "t1"); err == nil {
		t.Fatal("reader error swallowed")
	}
}

type assertErr struct{}

func (assertErr) Error() string { return "boom" }

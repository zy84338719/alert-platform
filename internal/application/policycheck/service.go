// Package policycheck is the read-only policy linter (P12-006). It validates
// what the write path already guards (matcher ops/regex, silence windows) —
// catching rows that entered the database some other way — and detects
// conflicts the write path cannot see:
//
//   - route receivers pointing at a missing or disabled channel,
//   - duplicate routes with identical matcher sets (one shadows the other),
//   - silences whose matchers overlap a route's (the silence will swallow that
//     route's pages),
//   - silences longer than a day (they mute the escalation ladder too).
//
// Every issue is located to the concrete object id (and the related object for
// pair conflicts), so the console can jump straight to the offending rule.
package policycheck

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/example/alert-platform/internal/application/policymgmt"
	"github.com/example/alert-platform/internal/application/routing"
)

// RuleVersion stamps reports: bump when the checks change.
const RuleVersion = "p12-006/v1"

// LongSilence flags silences that would also mute the escalation ladder.
const LongSilence = 24 * time.Hour

// PolicyReader is the read-only policy surface (policymgmt.Store shape).
type PolicyReader interface {
	ListRoutes(ctx context.Context, tenantID string) ([]*policymgmt.Route, error)
	ListSilences(ctx context.Context, tenantID string, includeExpired bool) ([]*policymgmt.Silence, error)
	ListChannels(ctx context.Context, tenantID string) ([]*policymgmt.Channel, error)
}

// Issue severities.
const (
	SeverityError   = "error"
	SeverityWarning = "warning"
)

// Issue is one finding, located to its object.
type Issue struct {
	Severity    string `json:"severity"` // error | warning
	Code        string `json:"code"`
	ObjectType  string `json:"object_type"` // route | silence | channel
	ObjectID    string `json:"object_id"`
	Message     string `json:"message"`
	RelatedType string `json:"related_type,omitempty"`
	RelatedID   string `json:"related_id,omitempty"`
}

// Counts is the inventory the checks ran over.
type Counts struct {
	Routes   int `json:"routes"`
	Silences int `json:"silences"`
	Channels int `json:"channels"`
}

// Report is the batch validation result.
type Report struct {
	RuleVersion string  `json:"rule_version"`
	Checked     Counts  `json:"checked"`
	Errors      int     `json:"errors"`
	Warnings    int     `json:"warnings"`
	Issues      []Issue `json:"issues"`
}

// Service runs the checks over one tenant's policies.
type Service struct{ policies PolicyReader }

// NewService builds the linter.
func NewService(policies PolicyReader) *Service { return &Service{policies: policies} }

// Validate runs every check and returns a deterministic, located report.
func (s *Service) Validate(ctx context.Context, tenantID string) (*Report, error) {
	if tenantID == "" {
		return nil, fmt.Errorf("tenant is required")
	}
	routes, err := s.policies.ListRoutes(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	silences, err := s.policies.ListSilences(ctx, tenantID, true)
	if err != nil {
		return nil, err
	}
	channels, err := s.policies.ListChannels(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	report := &Report{
		RuleVersion: RuleVersion,
		Checked:     Counts{Routes: len(routes), Silences: len(silences), Channels: len(channels)},
		Issues:      []Issue{},
	}
	add := func(sev, code, objType, objID, msg, relType, relID string) {
		report.Issues = append(report.Issues, Issue{
			Severity: sev, Code: code, ObjectType: objType, ObjectID: objID,
			Message: msg, RelatedType: relType, RelatedID: relID,
		})
	}

	channelEnabled := map[string]bool{}
	for _, ch := range channels {
		channelEnabled[ch.ChannelID] = ch.Enabled
	}

	// --- routes ---
	seenMatcherSets := map[string]string{} // canonical matcher set -> first route id
	for _, r := range routes {
		if err := routing.ValidateMatchers(r.Matchers); err != nil {
			add(SeverityError, "invalid_matcher", "route", r.PolicyID, err.Error(), "", "")
		}
		for _, rcv := range r.Receivers {
			if enabled, ok := channelEnabled[rcv.ChannelID]; !ok {
				add(SeverityError, "missing_channel", "route", r.PolicyID,
					fmt.Sprintf("receiver channel %s does not exist", rcv.ChannelID), "channel", rcv.ChannelID)
			} else if !enabled {
				add(SeverityWarning, "disabled_channel", "route", r.PolicyID,
					fmt.Sprintf("receiver channel %s is disabled (deliveries will be dead-lettered)", rcv.ChannelID), "channel", rcv.ChannelID)
			}
		}
		key := canonicalMatchers(r.Matchers)
		if first, ok := seenMatcherSets[key]; ok && key != "" {
			add(SeverityWarning, "duplicate_route", "route", r.PolicyID,
				"identical matcher set to another route (one of them shadows the other)", "route", first)
		} else if key != "" {
			seenMatcherSets[key] = r.PolicyID
		}
	}

	// --- silences ---
	now := time.Now()
	for _, sl := range silences {
		if err := routing.ValidateMatchers(sl.Matchers); err != nil {
			add(SeverityError, "invalid_matcher", "silence", sl.SilenceID, err.Error(), "", "")
		}
		if !sl.EndsAt.After(sl.StartsAt) {
			add(SeverityError, "invalid_window", "silence", sl.SilenceID,
				"ends_at must be after starts_at", "", "")
		} else if sl.EndsAt.Sub(sl.StartsAt) > LongSilence {
			add(SeverityWarning, "long_silence", "silence", sl.SilenceID,
				fmt.Sprintf("silence window %s exceeds %s — it also mutes escalation pages", sl.EndsAt.Sub(sl.StartsAt), LongSilence), "", "")
		}
		if !sl.EndsAt.After(now) {
			continue // expired silences cannot conflict with anything anymore
		}
		for _, r := range routes {
			shared := MatcherOverlap(sl.Matchers, r.Matchers)
			if len(shared) == 0 {
				continue
			}
			add(SeverityWarning, "silence_route_overlap", "silence", sl.SilenceID,
				"silence overlaps route matchers on ["+strings.Join(shared, ",")+"] — the route's pages will be suppressed",
				"route", r.PolicyID)
		}
	}

	// Deterministic order: errors before warnings, then object/code/related.
	sort.Slice(report.Issues, func(i, j int) bool {
		a, b := report.Issues[i], report.Issues[j]
		if a.Severity != b.Severity {
			return a.Severity < b.Severity // "error" < "warning"
		}
		if a.ObjectType != b.ObjectType {
			return a.ObjectType < b.ObjectType
		}
		if a.ObjectID != b.ObjectID {
			return a.ObjectID < b.ObjectID
		}
		if a.Code != b.Code {
			return a.Code < b.Code
		}
		return a.RelatedID < b.RelatedID
	})
	for _, is := range report.Issues {
		if is.Severity == SeverityError {
			report.Errors++
		} else {
			report.Warnings++
		}
	}
	return report, nil
}

// MatcherOverlap returns the label names both sides constrain compatibly.
// Unprovable combinations (regex vs regex, NEQ vs regex) are reported
// conservatively — the report is advisory, and a missed conflict is worse
// than a warning that needs a human look.
func MatcherOverlap(a, b []policymgmt.Matcher) []string {
	byName := map[string][]policymgmt.Matcher{}
	for _, m := range a {
		byName[m.Name] = append(byName[m.Name], m)
	}
	seen := map[string]bool{}
	var names []string
	for _, y := range b {
		for _, x := range byName[y.Name] {
			if constraintsCompatible(x, y) && !seen[y.Name] {
				seen[y.Name] = true
				names = append(names, y.Name)
			}
		}
	}
	sort.Strings(names)
	return names
}

// constraintsCompatible reports whether a label value can satisfy both
// matchers (same label name assumed). Invalid regexes are treated as
// non-matching — the invalid_matcher issue already covers them.
func constraintsCompatible(x, y policymgmt.Matcher) bool {
	reMatch := func(pattern, value string) bool {
		re, err := regexp.Compile(pattern)
		return err == nil && re.MatchString(value)
	}
	knownOp := func(op string) bool {
		return op == "EQ" || op == "NEQ" || op == "REGEX_IN" || op == "REGEX_NOT_IN"
	}
	if !knownOp(x.Op) || !knownOp(y.Op) {
		return false // unknown ops are invalid matchers, reported separately
	}
	switch {
	case x.Op == "EQ" && y.Op == "EQ":
		return x.Value == y.Value
	case x.Op == "EQ" && y.Op == "REGEX_IN":
		return reMatch(y.Value, x.Value)
	case x.Op == "REGEX_IN" && y.Op == "EQ":
		return reMatch(x.Value, y.Value)
	case x.Op == "EQ" && y.Op == "REGEX_NOT_IN":
		return !reMatch(y.Value, x.Value)
	case x.Op == "REGEX_NOT_IN" && y.Op == "EQ":
		return !reMatch(x.Value, y.Value)
	case x.Op == "NEQ" && y.Op == "EQ":
		return x.Value != y.Value
	case x.Op == "EQ" && y.Op == "NEQ":
		return y.Value != x.Value
	default:
		// NEQ/NEQ, NEQ/REGEX*, REGEX_IN/REGEX_IN, REGEX_IN/REGEX_NOT_IN:
		// satisfiability is possible in general — report conservatively.
		return true
	}
}

// canonicalMatchers renders a matcher set order-insensitively for duplicate
// detection (route creation order is preserved but semantics are sets).
func canonicalMatchers(ms []policymgmt.Matcher) string {
	if len(ms) == 0 {
		return ""
	}
	parts := make([]string, 0, len(ms))
	for _, m := range ms {
		parts = append(parts, m.Name+"|"+m.Op+"|"+m.Value)
	}
	sort.Strings(parts)
	return strings.Join(parts, ";")
}

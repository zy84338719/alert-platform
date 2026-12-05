// Package policysim is the zero-side-effect policy simulator (P12-005): it
// replays a historical event window through the SAME routing evaluator the
// real pipeline uses (docs/04 §5 order: route → silence → default fallback)
// and reports the decision each event WOULD get under the current policies,
// plus the escalation preview at the window end. It performs reads only.
//
// The parity contract: for the same policies and the same event, the simulated
// decision must equal what the live pipeline enqueued (receivers, policy
// version, silenced status). The PG integration test snapshots the real
// notification_outbox and compares it against Simulate.
package policysim

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/example/alert-platform/internal/application/escalation"
	"github.com/example/alert-platform/internal/application/policymgmt"
	"github.com/example/alert-platform/internal/application/query"
	"github.com/example/alert-platform/internal/application/routing"
)

// RuleVersion stamps simulation results: bump it when the evaluation semantics
// change, so stored comparisons remain explainable.
const RuleVersion = "p12-005/v1"

// MaxWindow bounds one simulation run (the event reader is capped too).
const MaxWindow = 24 * time.Hour

// MaxEvents caps the replay size (the reader fetches the newest events; the
// replay itself is sorted chronologically).
const MaxEvents = 500

// PolicyReader loads the CURRENT policies (policymgmt.Store shape).
type PolicyReader interface {
	ListRoutes(ctx context.Context, tenantID string) ([]*policymgmt.Route, error)
	ListSilences(ctx context.Context, tenantID string, includeExpired bool) ([]*policymgmt.Silence, error)
	ListChannels(ctx context.Context, tenantID string) ([]*policymgmt.Channel, error)
}

// EventReader reads the historical event window (query.Store shape).
type EventReader interface {
	ListEvents(ctx context.Context, f query.EventFilter) ([]query.Event, error)
}

// EscalationReader previews the on-call ladder at an explicit instant.
type EscalationReader interface {
	EscalationPreview(ctx context.Context, tenantID string, every time.Duration, at time.Time) ([]EscalationItem, error)
}

// EscalationItem is one incident that would escalate at the window end.
type EscalationItem struct {
	IncidentID string    `json:"incident_id"`
	CreatedAt  time.Time `json:"created_at"`
	Stage      int       `json:"stage"`
}

// Receiver is one resolved destination (matches the outbox row shape).
type Receiver struct {
	ChannelID    string `json:"channel_id"`
	ReceiverID   string `json:"receiver_id"`
	SendResolved bool   `json:"send_resolved"`
}

// Decision is the simulated outcome for one event.
type Decision struct {
	EventID          string     `json:"event_id"`
	OccurredAt       time.Time  `json:"occurred_at"`
	AlertName        string     `json:"alert_name"`
	Severity         string     `json:"severity"`
	ClusterID        string     `json:"cluster_id"`
	NotificationType string     `json:"notification_type"` // firing | resolved
	PolicyVersion    int64      `json:"policy_version"`    // 0 = default-channel fallback
	MatchedRoute     bool       `json:"matched_route"`
	SilencedBy       string     `json:"silenced_by,omitempty"`
	Receivers        []Receiver `json:"receivers"`
}

// Report is the full simulation result (map-shaped JSON for the ops endpoint).
type Report struct {
	RuleVersion  string           `json:"rule_version"`
	From         time.Time        `json:"from"`
	To           time.Time        `json:"to"`
	Evaluated    int              `json:"evaluated"`
	Skipped      int              `json:"skipped"` // occurrences / non-lifecycle signals
	RouteCount   int              `json:"route_count"`
	SilenceCount int              `json:"silence_count"`
	Decisions    []Decision       `json:"decisions"`
	Escalation   []EscalationItem `json:"escalation_preview"`
}

// Service wires the simulator over its read ports.
type Service struct {
	policies PolicyReader
	events   EventReader
	escal    EscalationReader
}

// NewService builds the simulator.
func NewService(policies PolicyReader, events EventReader, escal EscalationReader) *Service {
	return &Service{policies: policies, events: events, escal: escal}
}

// Simulate replays [from, to) and returns the decisions. Zero side effects:
// the ONLY writes in this package would be logging, and there are none.
func (s *Service) Simulate(ctx context.Context, tenantID string, from, to time.Time, limit int) (*Report, error) {
	if tenantID == "" {
		return nil, errors.New("tenant is required")
	}
	if to.IsZero() {
		to = time.Now().UTC()
	}
	if from.IsZero() {
		from = to.Add(-time.Hour)
	}
	if !to.After(from) {
		return nil, errors.New("to must be after from")
	}
	if to.Sub(from) > MaxWindow {
		return nil, fmt.Errorf("window exceeds %s", MaxWindow)
	}
	if limit <= 0 || limit > MaxEvents {
		limit = MaxEvents
	}

	routes, err := s.policies.ListRoutes(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	silences, err := s.policies.ListSilences(ctx, tenantID, true) // a silence must be judged at the EVENT time
	if err != nil {
		return nil, err
	}
	channels, err := s.policies.ListChannels(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	defaultChannel := ""
	for _, ch := range channels {
		if ch.Enabled && ch.IsDefault {
			defaultChannel = ch.ChannelID
			break
		}
	}

	events, err := s.events.ListEvents(ctx, query.EventFilter{TenantID: tenantID, From: from, To: to, Limit: limit})
	if err != nil {
		return nil, err
	}
	// Deterministic replay order: event time, then event id.
	sort.Slice(events, func(i, j int) bool {
		if !events[i].OccurredAt.Equal(events[j].OccurredAt) {
			return events[i].OccurredAt.Before(events[j].OccurredAt)
		}
		return events[i].EventID < events[j].EventID
	})

	rRoutes := toRoutingRoutes(routes)
	rSilences := toRoutingSilences(silences)

	report := &Report{
		RuleVersion: RuleVersion, From: from.UTC(), To: to.UTC(),
		RouteCount: len(rRoutes), SilenceCount: len(rSilences),
		Decisions: make([]Decision, 0, len(events)),
	}
	for _, ev := range events {
		var ntype string
		switch ev.Signal {
		case "firing":
			ntype = "firing"
		case "resolved":
			ntype = "resolved"
		default:
			// occurrence / no_data / info carry no routing decision (docs/03 §4).
			report.Skipped++
			continue
		}
		dec := routing.EvaluateForStateChange(rRoutes, rSilences, ev.Labels, ntype, ev.OccurredAt)
		d := Decision{
			EventID: ev.EventID, OccurredAt: ev.OccurredAt.UTC(),
			AlertName: ev.AlertName, Severity: ev.Severity, ClusterID: ev.ClusterID,
			NotificationType: ntype, PolicyVersion: dec.PolicyVersion,
			MatchedRoute: dec.PolicyVersion != 0, SilencedBy: dec.SilencedBy,
		}
		for _, rcv := range dec.Receivers {
			d.Receivers = append(d.Receivers, Receiver{
				ChannelID: rcv.ChannelID, ReceiverID: rcv.ReceiverID, SendResolved: rcv.SendResolved,
			})
		}
		// Mirror the live enqueue fallback exactly: no route matched ⇒ the
		// tenant's enabled default channel (policy_version stays 0); no default
		// ⇒ the alert would be unrouted (no notification).
		if len(d.Receivers) == 0 && defaultChannel != "" {
			d.Receivers = []Receiver{{ChannelID: defaultChannel, ReceiverID: "default", SendResolved: true}}
		}
		report.Evaluated++
		report.Decisions = append(report.Decisions, d)
	}

	report.Escalation, err = s.escal.EscalationPreview(ctx, tenantID, escalation.EscalateAfter, to)
	if err != nil {
		return nil, err
	}
	if report.Escalation == nil {
		report.Escalation = []EscalationItem{}
	}
	return report, nil
}

func toRoutingRoutes(rs []*policymgmt.Route) []routing.Route {
	out := make([]routing.Route, 0, len(rs))
	for _, r := range rs {
		rr := routing.Route{Version: r.Version, Priority: int32(r.Priority), Matchers: r.Matchers}
		for _, rcv := range r.Receivers {
			// policymgmt.RouteReceiver is an alias of routing.Receiver (R32).
			rr.Receivers = append(rr.Receivers, routing.Receiver(rcv))
		}
		out = append(out, rr)
	}
	return out
}

func toRoutingSilences(ss []*policymgmt.Silence) []routing.Silence {
	out := make([]routing.Silence, 0, len(ss))
	for _, sl := range ss {
		out = append(out, routing.Silence{
			ID: sl.SilenceID, Matchers: sl.Matchers,
			StartsAt: sl.StartsAt, EndsAt: sl.EndsAt, Version: sl.Version,
		})
	}
	return out
}

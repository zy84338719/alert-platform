// Package rules implements platform-side metric alert rules (P13 治理/规则配置):
// a threshold over ONE whitelisted metric-center metric, evaluated by the
// worker and fed back into the normal ingest pipeline — so a rule hit becomes
// an ordinary alert and inherits dedupe (receipts), correlation, incidents and
// notifications unchanged. PromQL is never accepted from the API: the
// expression stays server-side in the metrics catalog whitelist (P10-006).
package rules

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/example/alert-platform/gen/go/alert/event/v1"
	"github.com/example/alert-platform/internal/application/metricsquery"
	"github.com/example/alert-platform/internal/application/worker"
	"github.com/oekit/logx"
)

// Comparators and severities are closed sets: they are persisted CHECK-ed and
// re-validated on read, so a hand-edited row can never become a live rule.
var (
	comparators = map[string]string{"gt": ">", "ge": "≥", "lt": "<", "le": "≤"}
	severities  = map[string]eventv1.Severity{
		"CRITICAL": eventv1.Severity_SEVERITY_CRITICAL,
		"ERROR":    eventv1.Severity_SEVERITY_ERROR,
		"WARNING":  eventv1.Severity_SEVERITY_WARNING,
		"INFO":     eventv1.Severity_SEVERITY_INFO,
	}
)

// Rule is one threshold over one metric-center catalog entry.
type Rule struct {
	ID         string    `json:"rule_id"`
	TenantID   string    `json:"tenant_id"`
	Name       string    `json:"name"`
	Metric     string    `json:"metric"`
	Comparator string    `json:"comparator"` // gt|ge|lt|le
	Threshold  float64   `json:"threshold"`
	ForSeconds int       `json:"for_seconds"`
	Severity   string    `json:"severity"` // CRITICAL|ERROR|WARNING|INFO
	Namespace  string    `json:"namespace"`
	ClusterID  string    `json:"cluster_id"`
	SourceID   string    `json:"source_id"`
	Enabled    bool      `json:"enabled"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
	Version    int64     `json:"version"`
}

// ErrInvalid wraps every write-time validation failure (HTTP 400).
var ErrInvalid = errors.New("invalid rule")

// ErrNotFound reports an unknown or foreign-tenant rule id (HTTP 404).
var ErrNotFound = errors.New("rule not found")

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, args...))
}

// Validate enforces the write-time contract. knownMetric reports whether the
// metrics catalog knows the name (the catalog is the PromQL whitelist).
func Validate(r *Rule, knownMetric func(string) bool) error {
	if r == nil {
		return invalid("rule is required")
	}
	if strings.TrimSpace(r.Name) == "" {
		return invalid("name is required")
	}
	if len(r.Name) > 120 {
		return invalid("name is too long (max 120)")
	}
	if knownMetric != nil && !knownMetric(r.Metric) {
		return invalid("unknown metric %q (see /metrics/v1/catalog)", r.Metric)
	}
	if _, ok := comparators[r.Comparator]; !ok {
		return invalid("comparator must be one of gt|ge|lt|le")
	}
	if _, ok := severities[r.Severity]; !ok {
		return invalid("severity must be one of CRITICAL|ERROR|WARNING|INFO")
	}
	if r.ForSeconds < 0 || r.ForSeconds > 3600 {
		return invalid("for_seconds must be within [0,3600]")
	}
	if r.ForSeconds > 0 && r.ForSeconds < 15 {
		return invalid("for_seconds must be 0 or >= 15 (evaluation step is 15s)")
	}
	return nil
}

// Store is the persistence port (infrastructure/postgres).
type Store interface {
	Create(ctx context.Context, r *Rule) error
	List(ctx context.Context, tenantID string) ([]*Rule, error)
	SetEnabled(ctx context.Context, tenantID, id string, enabled bool) (*Rule, error)
	Delete(ctx context.Context, tenantID, id string) error
	ListEnabled(ctx context.Context) ([]*Rule, error)
}

// Service is the tenant-scoped CRUD surface used by the HTTP adapter.
type Service struct{ store Store }

func NewService(store Store) *Service { return &Service{store: store} }

// Create validates and persists a rule for the calling tenant.
func (s *Service) Create(ctx context.Context, r *Rule, knownMetric func(string) bool) (*Rule, error) {
	if err := Validate(r, knownMetric); err != nil {
		return nil, err
	}
	r.ID = uuid.NewString()
	r.Enabled = true
	r.Version = 1
	r.CreatedAt = time.Now().UTC()
	r.UpdatedAt = r.CreatedAt
	if err := s.store.Create(ctx, r); err != nil {
		return nil, err
	}
	return r, nil
}

func (s *Service) List(ctx context.Context, tenantID string) ([]*Rule, error) {
	return s.store.List(ctx, tenantID)
}

func (s *Service) SetEnabled(ctx context.Context, tenantID, id string, enabled bool) (*Rule, error) {
	return s.store.SetEnabled(ctx, tenantID, id, enabled)
}

func (s *Service) Delete(ctx context.Context, tenantID, id string) error {
	return s.store.Delete(ctx, tenantID, id)
}

// QueryPort is the metrics-center read port (infrastructure/promclient).
type QueryPort interface {
	Query(ctx context.Context, name, tenantID string, platform bool, start, end time.Time, step time.Duration) (metricsquery.Result, error)
}

// EmitPort is the ingest port: a rule verdict enters the pipeline exactly like
// a vendor push, so downstream semantics are shared, not reimplemented.
type EmitPort interface {
	PushBatch(ctx context.Context, batchID string, events []*eventv1.AlertEvent) (string, error)
}

// Leaser is the single-flight lease port (postgres store).
type Leaser interface {
	AcquireLease(ctx context.Context, owner string, ttl time.Duration) (bool, error)
	ReleaseLease(ctx context.Context, owner string) error
}

// Engine evaluates enabled rules. One replica holds the lease, so a scaled-out
// worker cannot double-emit (the receipts layer would absorb it anyway).
type Engine struct {
	store    Store
	query    QueryPort
	emit     EmitPort
	leaser   Leaser
	owner    string
	interval time.Duration
	step     time.Duration
	// breaching is the last verdict per rule, used to emit a single RESOLVED
	// edge when a breach clears (in-memory: a restart re-emits FIRING, which
	// the receipts layer deduplicates).
	breaching map[string]bool
	now       func() time.Time
}

func NewEngine(store Store, query QueryPort, emit EmitPort, leaser Leaser, owner string) *Engine {
	return &Engine{store: store, query: query, emit: emit, leaser: leaser, owner: owner,
		interval: 30 * time.Second, step: 15 * time.Second, breaching: map[string]bool{}, now: time.Now}
}

func (e *Engine) Run(ctx context.Context) error {
	logx.CtxInfo(ctx, "rule engine started", "interval", e.interval.String(), "step", e.step.String(),
		"leased", e.owner != "" && e.leaser != nil)
	loop := worker.LeasedLoop{Interval: e.interval, Name: "rule-engine", Task: e.RunOnce}
	if e.owner != "" && e.leaser != nil {
		loop.Owner = e.owner
		loop.Acquire = e.leaser.AcquireLease
		loop.Release = e.leaser.ReleaseLease
	}
	return loop.Run(ctx)
}

// RunOnce evaluates every enabled rule once (also the test/ops entry point).
func (e *Engine) RunOnce(ctx context.Context) {
	enabled, err := e.store.ListEnabled(ctx)
	if err != nil {
		logx.CtxError(ctx, "rule engine: list enabled rules failed", logx.ErrKey, err)
		return
	}
	logx.CtxInfo(ctx, "rule engine tick", "enabled_rules", len(enabled))
	for _, r := range enabled {
		if err := e.evaluate(ctx, r); err != nil {
			logx.CtxError(ctx, "rule engine: evaluation failed", logx.ErrKey, err, "rule", r.Name, "id", r.ID)
		}
	}
}

func (e *Engine) evaluate(ctx context.Context, r *Rule) error {
	now := e.now().UTC()
	window := time.Duration(r.ForSeconds) * time.Second
	if window < 2*time.Minute {
		window = 2 * time.Minute // enough trailing points to prove "for"
	}
	// Scope by the metric's tier (P13 fix): platform-tier rules evaluate the
	// installation-wide series; tenant-tier rules MUST be evaluated with the
	// rule owner's tenant matcher — querying them as platform returned every
	// tenant's series and attributed another tenant's value to this rule.
	platform := metricsquery.TierOf(r.Metric) != metricsquery.TierTenant
	res, err := e.query.Query(ctx, r.Metric, r.TenantID, platform, now.Add(-window), now, e.step)
	if err != nil {
		return fmt.Errorf("query %s: %w", r.Metric, err)
	}
	value, breaching, ok := judge(res, r, e.step)
	if !ok {
		return nil // no data yet: never invent a verdict
	}
	was := e.breaching[r.ID]
	e.breaching[r.ID] = breaching
	switch {
	case breaching:
		return e.emitVerdict(ctx, r, now, value, eventv1.EventSignal_EVENT_SIGNAL_FIRING)
	case was:
		delete(e.breaching, r.ID)
		return e.emitVerdict(ctx, r, now, value, eventv1.EventSignal_EVENT_SIGNAL_RESOLVED)
	}
	return nil
}

// judge computes the aggregate value (worst series) and whether the predicate
// has held for the rule's whole "for" window.
func judge(res metricsquery.Result, r *Rule, step time.Duration) (float64, bool, bool) {
	type point struct{ ts, v float64 }
	var latest []point
	for _, s := range res.Series {
		if len(s.Points) == 0 {
			continue
		}
		last := s.Points[len(s.Points)-1]
		latest = append(latest, point{ts: last[0], v: last[1]})
	}
	if len(latest) == 0 {
		return 0, false, false
	}
	// Worst series depends on direction: gt/ge watch the maximum, lt/le the
	// minimum. The old code always took the maximum, so a lt/le rule over
	// multiple series never fired while ANY other series sat above the line.
	var value float64
	if r.Comparator == "lt" || r.Comparator == "le" {
		value = math.MaxFloat64
		for _, p := range latest {
			if p.v < value {
				value = p.v
			}
		}
	} else {
		for _, p := range latest {
			if p.v > value {
				value = p.v
			}
		}
	}

	if !compare(value, r.Comparator, r.Threshold) {
		return value, false, true
	}
	need := int(time.Duration(r.ForSeconds) * time.Second / step)
	if need <= 1 {
		return value, true, true
	}
	// Sustained: the tail of one series must breach for the whole window.
	for _, s := range res.Series {
		pts := s.Points
		if len(pts) < need {
			continue
		}
		held := true
		for _, p := range pts[len(pts)-need:] {
			if !compare(p[1], r.Comparator, r.Threshold) {
				held = false
				break
			}
		}
		if held {
			return value, true, true
		}
	}
	return value, false, true
}

func compare(v float64, cmp string, t float64) bool {
	switch cmp {
	case "gt":
		return v > t
	case "ge":
		return v >= t
	case "lt":
		return v < t
	case "le":
		return v <= t
	}
	return false
}

// StableLabels returns the identity-bearing labels of a rule. They MUST be
// identical for the FIRING and RESOLVED verdicts: the alert fingerprint hashes
// every label (ingest.Identity.Dimensions), so a missing label makes the
// recovery a different alert and leaves the firing one behind forever.
func StableLabels(r *Rule) map[string]string {
	return map[string]string{
		"metric":    r.Metric,
		"rule":      r.Name,
		"threshold": comparators[r.Comparator] + " " + strconv.FormatFloat(r.Threshold, 'f', -1, 64),
	}
}

// emitVerdict pushes one verdict into the ingest pipeline. The batch id is
// minute-bucketed so a persistent breach emits one durable event per minute
// (the alert's last_seen advances) instead of one per 30s tick.
func (e *Engine) emitVerdict(ctx context.Context, r *Rule, now time.Time, value float64, signal eventv1.EventSignal) error {
	bucket := now.Unix() / 60
	batchID := fmt.Sprintf("rule-%s-%d", r.ID, bucket)
	eventID := fmt.Sprintf("rule:%s:%d:%s", r.ID, bucket, strings.ToLower(signal.String()))
	ev := &eventv1.AlertEvent{
		EventId:     eventID,
		TransportId: eventID,
		EventKey:    eventID,
		TenantId:    r.TenantID,
		Source: &eventv1.SourceRef{
			SourceId:       r.SourceID,
			SourceType:     eventv1.SourceType_SOURCE_TYPE_CUSTOM,
			ExternalRuleId: r.Metric,
			SourceVersion:  "rule-engine/v1",
		},
		Resource: &eventv1.ResourceRef{
			ClusterId:    r.ClusterID,
			Namespace:    r.Namespace,
			ResourceType: "metric",
			ResourceUid:  r.ID,
			ResourceName: r.Metric,
		},
		Kind:      eventv1.EventKind_EVENT_KIND_STATEFUL,
		Signal:    signal,
		Severity:  severities[r.Severity],
		AlertName: r.Name,
		// Labels are STATIC per rule: they feed the alert fingerprint
		// (tenant|source|rule|cluster|entity_uid|dimensions), so a per-tick
		// value in labels would fork a new alert every evaluation. The live
		// value travels in annotations instead.
		Labels: StableLabels(r),
		Annotations: map[string]string{"value": strconv.FormatFloat(value, 'f', -1, 64),
			"summary": fmt.Sprintf("%s: %s %s %.4g (当前 %.4g)", r.Name, r.Metric,
				comparators[r.Comparator], r.Threshold, value)},
		OccurredAt: timestamppb.New(now),
		ReceivedAt: timestamppb.New(now),
		StartsAt:   timestamppb.New(now),
	}
	if signal == eventv1.EventSignal_EVENT_SIGNAL_RESOLVED {
		ev.EndsAt = timestamppb.New(now)
	}
	if _, err := e.emit.PushBatch(ctx, batchID, []*eventv1.AlertEvent{ev}); err != nil {
		return fmt.Errorf("emit verdict: %w", err)
	}
	logx.CtxInfo(ctx, "rule verdict emitted", "rule", r.Name, "signal", signal.String(),
		"metric", r.Metric, "value", value, "threshold", r.Threshold)
	return nil
}

// rules_api.go is the metric-rule management surface (P13 治理/规则配置).
//
// Deliberate deviation from the generated router, same as console.Register and
// audit_api.go: these endpoints were added after the P10-007 IDL freeze and are
// hand-registered so a console feature cannot force a full hz regeneration in
// the field. They keep the platform's unified envelope (mw.SuccessResp /
// mw.Fail) and the authn/RBAC + audit path of every other management API; the
// follow-up is to lift them into proto/alert/rule/v1 when the IDL is next
// regenerated (docs/07).
package v1

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/protocol/consts"

	eventv1 "github.com/example/alert-platform/gen/go/alert/event/v1"
	"github.com/example/alert-platform/internal/application/authn"
	"github.com/example/alert-platform/internal/application/metricsquery"
	"github.com/example/alert-platform/internal/application/rules"
	"github.com/example/alert-platform/internal/application/sourcereg"
	"github.com/oekit/logx"
	mw "github.com/oekit/middleware"
	ekiterrors "github.com/oekit/pkg/errors"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// RuleService is bound by cmd wiring; nil fails closed with 503.
var RuleService *rules.Service

func SetRuleService(svc *rules.Service) { RuleService = svc }

// ruleEngineSourceName is the single platform-owned source every rule verdict
// is attributed to (type CUSTOM, so vendors and rules stay distinguishable in
// the sources page and in audit).
const ruleEngineSourceName = "platform-rule-engine"

// RegisterRules mounts the metric-rule management API.
func RegisterRules(h *server.Hertz) {
	h.GET("/rules/v1", ListRules)
	h.POST("/rules/v1", CreateRule)
	h.PATCH("/rules/v1/:rule_id", SetRuleEnabled)
	h.DELETE("/rules/v1/:rule_id", DeleteRule)
}

func ruleSvcOr503(ctx context.Context, c *app.RequestContext) *rules.Service {
	if RuleService == nil {
		mw.Fail(ctx, c, ekiterrors.NewBizErrorWithStatus(50310, 503, "rule service not wired"))
		return nil
	}
	return RuleService
}

// knownMetric is the metrics-catalog whitelist as a predicate: a rule can only
// reference a metric the center already knows, so no caller-supplied PromQL
// ever reaches Prometheus.
func knownMetric() func(string) bool {
	names := map[string]bool{}
	for _, m := range metricsquery.CatalogFor(true) {
		names[m.Name] = true
	}
	return func(name string) bool { return names[name] }
}

type ruleView struct {
	RuleID     string  `json:"rule_id"`
	TenantID   string  `json:"tenant_id"`
	Name       string  `json:"name"`
	Metric     string  `json:"metric"`
	Comparator string  `json:"comparator"`
	Threshold  float64 `json:"threshold"`
	ForSeconds int     `json:"for_seconds"`
	Severity   string  `json:"severity"`
	Namespace  string  `json:"namespace"`
	ClusterID  string  `json:"cluster_id"`
	SourceID   string  `json:"source_id"`
	Enabled    bool    `json:"enabled"`
	Version    int64   `json:"version"`
	CreatedAt  string  `json:"created_at"`
	UpdatedAt  string  `json:"updated_at"`
}

func toRuleView(r *rules.Rule) *ruleView {
	return &ruleView{
		RuleID: r.ID, TenantID: r.TenantID, Name: r.Name, Metric: r.Metric,
		Comparator: r.Comparator, Threshold: r.Threshold, ForSeconds: r.ForSeconds,
		Severity: r.Severity, Namespace: r.Namespace, ClusterID: r.ClusterID,
		SourceID: r.SourceID, Enabled: r.Enabled, Version: r.Version,
		CreatedAt: r.CreatedAt.UTC().Format("2006-01-02T15:04:05Z"),
		UpdatedAt: r.UpdatedAt.UTC().Format("2006-01-02T15:04:05Z"),
	}
}

// ListRules . @router /rules/v1 [GET]
func ListRules(ctx context.Context, c *app.RequestContext) {
	id, ok := requirePerm(ctx, c, authn.PermPoliciesRead)
	if !ok {
		return
	}
	svc := ruleSvcOr503(ctx, c)
	if svc == nil {
		return
	}
	list, err := svc.List(ctx, id.TenantID)
	if err != nil {
		mw.Fail(ctx, c, ekiterrors.NewBizErrorWithStatus(50001, 500, "list rules failed"))
		return
	}
	views := make([]*ruleView, 0, len(list))
	for _, r := range list {
		views = append(views, toRuleView(r))
	}
	mw.SuccessResp(c, map[string]any{"rules": views})
}

type createRuleRequest struct {
	Name       string  `json:"name"`
	Metric     string  `json:"metric"`
	Comparator string  `json:"comparator"`
	Threshold  float64 `json:"threshold"`
	ForSeconds int     `json:"for_seconds"`
	Severity   string  `json:"severity"`
	Namespace  string  `json:"namespace"`
	ClusterID  string  `json:"cluster_id"`
}

// CreateRule . @router /rules/v1 [POST]
func CreateRule(ctx context.Context, c *app.RequestContext) {
	var req createRuleRequest
	if !bindReq(ctx, c, &req) {
		return
	}
	id, ok := requirePerm(ctx, c, authn.PermPoliciesWrite)
	if !ok {
		return
	}
	svc := ruleSvcOr503(ctx, c)
	if svc == nil {
		return
	}
	sourceID, err := ensureRuleEngineSource(ctx, id.TenantID, req.ClusterID)
	if err != nil {
		mw.Fail(ctx, c, ekiterrors.NewBizErrorWithStatus(50301, 503, "source registry unavailable: "+err.Error()))
		return
	}
	r, err := svc.Create(ctx, &rules.Rule{
		TenantID: id.TenantID, Name: strings.TrimSpace(req.Name), Metric: req.Metric,
		Comparator: req.Comparator, Threshold: req.Threshold, ForSeconds: req.ForSeconds,
		Severity: strings.ToUpper(req.Severity), Namespace: req.Namespace,
		ClusterID: req.ClusterID, SourceID: sourceID,
	}, knownMetric())
	if err != nil {
		if errors.Is(err, rules.ErrInvalid) {
			failBadRequest(ctx, c, err)
			return
		}
		failBadRequest(ctx, c, err)
		return
	}
	audit(ctx, id.TenantID, id.ActorID, "rule.create", "alert_rule", r.ID,
		map[string]any{"name": r.Name, "metric": r.Metric, "threshold": r.Threshold})
	c.JSON(consts.StatusCreated, map[string]any{"code": 0, "data": toRuleView(r), "message": "success"})
}

// ensureRuleEngineSource returns the tenant's CUSTOM source for rule verdicts,
// creating it once. Rule hits are attributed to it (type CUSTOM), so they stay
// distinguishable from vendor pushes in the sources page and in audit.
func ensureRuleEngineSource(ctx context.Context, tenantID, clusterID string) (string, error) {
	if SourceRegistry == nil {
		return "", errors.New("source registry not wired")
	}
	existing, err := SourceRegistry.List(ctx, tenantID, true)
	if err != nil {
		return "", err
	}
	for _, s := range existing {
		if s.Name == ruleEngineSourceName && s.SourceType == eventv1.SourceType_SOURCE_TYPE_CUSTOM {
			return s.SourceID, nil
		}
	}
	if clusterID == "" {
		clusterID = "default"
	}
	created, _, err := SourceRegistry.Create(ctx, &sourcereg.Source{
		TenantID: tenantID, Name: ruleEngineSourceName,
		SourceType: eventv1.SourceType_SOURCE_TYPE_CUSTOM,
		ClusterID:  clusterID, VendorVersion: "rule-engine/v1",
	})
	if err != nil {
		return "", err
	}
	return created.SourceID, nil
}

// resolveRuleAlert pushes one RESOLVED verdict for a rule that will no longer be
// evaluated (disabled or deleted), so its alert does not linger as firing
// forever. Idempotent by construction: minute-bucketed event id.
func resolveRuleAlert(ctx context.Context, r *rules.Rule) {
	if Ingest == nil {
		return
	}
	now := time.Now().UTC()
	eventID := "rule:" + r.ID + ":resolve:" + strconv.FormatInt(now.Unix()/60, 10)
	ev := &eventv1.AlertEvent{
		EventId: eventID, TransportId: eventID, EventKey: eventID,
		TenantId: r.TenantID,
		Source: &eventv1.SourceRef{SourceId: r.SourceID, SourceType: eventv1.SourceType_SOURCE_TYPE_CUSTOM,
			ExternalRuleId: r.Metric, SourceVersion: "rule-engine/v1"},
		Resource: &eventv1.ResourceRef{ClusterId: r.ClusterID, Namespace: r.Namespace,
			ResourceType: "metric", ResourceUid: r.ID, ResourceName: r.Metric},
		Kind:       eventv1.EventKind_EVENT_KIND_STATEFUL,
		Signal:     eventv1.EventSignal_EVENT_SIGNAL_RESOLVED,
		Severity:   eventv1.Severity_SEVERITY_INFO,
		AlertName:  r.Name,
		Labels:     rules.StableLabels(r),
		OccurredAt: timestamppb.New(now), ReceivedAt: timestamppb.New(now),
		StartsAt: timestamppb.New(now), EndsAt: timestamppb.New(now),
	}
	if _, err := Ingest.PushBatch(ctx, "rule-resolve-"+r.ID+"-"+strconv.FormatInt(now.Unix()/60, 10), []*eventv1.AlertEvent{ev}); err != nil {
		logx.CtxWarn(ctx, "rule resolve emit failed", logx.ErrKey, err, "rule", r.Name)
	}
}

// SetRuleEnabled . @router /rules/v1/{rule_id} [PATCH]
func SetRuleEnabled(ctx context.Context, c *app.RequestContext) {
	var req struct {
		Enabled *bool `json:"enabled"`
	}
	if !bindReq(ctx, c, &req) {
		return
	}
	id, ok := requirePerm(ctx, c, authn.PermPoliciesWrite)
	if !ok {
		return
	}
	svc := ruleSvcOr503(ctx, c)
	if svc == nil {
		return
	}
	if req.Enabled == nil {
		failBadRequest(ctx, c, errString("enabled is required"))
		return
	}
	r, err := svc.SetEnabled(ctx, id.TenantID, c.Param("rule_id"), *req.Enabled)
	if err != nil {
		if failOn(ctx, c, err, rules.ErrNotFound, 40401, "rule not found") {
			return
		}
		mw.Fail(ctx, c, ekiterrors.NewBizErrorWithStatus(50001, 500, "update rule failed"))
		return
	}
	// A disabled rule stops being evaluated, so nothing would ever clear its
	// alert: resolve it here (same ingest path as a normal recovery).
	if !r.Enabled {
		resolveRuleAlert(ctx, r)
	}
	audit(ctx, id.TenantID, id.ActorID, "rule.set_enabled", "alert_rule", r.ID,
		map[string]any{"enabled": r.Enabled})
	mw.SuccessResp(c, toRuleView(r))
}

// DeleteRule . @router /rules/v1/{rule_id} [DELETE]
func DeleteRule(ctx context.Context, c *app.RequestContext) {
	id, ok := requirePerm(ctx, c, authn.PermPoliciesWrite)
	if !ok {
		return
	}
	svc := ruleSvcOr503(ctx, c)
	if svc == nil {
		return
	}
	ruleID := c.Param("rule_id")
	before, _ := svc.List(ctx, id.TenantID)
	if err := svc.Delete(ctx, id.TenantID, ruleID); err != nil {
		if failOn(ctx, c, err, rules.ErrNotFound, 40401, "rule not found") {
			return
		}
		mw.Fail(ctx, c, ekiterrors.NewBizErrorWithStatus(50001, 500, "delete rule failed"))
		return
	}
	for _, r := range before {
		if r.ID == ruleID {
			resolveRuleAlert(ctx, r)
		}
	}
	audit(ctx, id.TenantID, id.ActorID, "rule.delete", "alert_rule", ruleID, nil)
	mw.SuccessResp(c, map[string]any{"deleted": ruleID})
}

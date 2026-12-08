// respond.go consolidates the handler boilerplate that used to be copy-pasted
// across every *_service.go: request binding (27×), fail-closed wiring guards
// (23 call sites over six helpers), sentinel-error → HTTP mapping (14×). The
// guards on the handwritten ops/middleware surfaces (platform_api, audit_api,
// ingest_auth, extwebhook) keep their own envelopes on purpose. Wire shapes
// are unchanged; the only deliberate behavioral fix is splitting the
// duplicated body codes — metrics previously reused policy's 50306 and
// history reused incident's 50307 (both copy-paste residue), so 503xx is now
// one-code-per-surface.
//
// 50300 ingest · 50301 source registry · 50304 query · 50305 authn ·
// 50306 policy · 50307 incident · 50308 metrics · 50309 history.
package v1

import (
	"context"
	"errors"
	"strconv"

	"github.com/cloudwego/hertz/pkg/app"

	mw "github.com/oekit/middleware"
	ekiterrors "github.com/oekit/pkg/errors"

	"github.com/example/alert-platform/internal/application/history"
	"github.com/example/alert-platform/internal/application/incident"
	"github.com/example/alert-platform/internal/application/ingest"
	"github.com/example/alert-platform/internal/application/metricsquery"
	"github.com/example/alert-platform/internal/application/policymgmt"
	"github.com/example/alert-platform/internal/application/query"
)

// queryStr reads a GET query parameter, falling back to the IDL-bound field.
//
// hz's generated request structs carry protobuf/json tags but no hertz query
// tags, so BindAndValidate never fills the (api.query) fields: req.GetStatus()
// and friends stayed empty and every GET filter was silently ignored (measured
// on k3s43: /incidents/v1?status=open returned all 46 rows, and
// /alerts/v1?severity=… returned the full set). Reading c.Query explicitly is
// this repo's stated convention for GET parameters (platform_api, audit_api).
func queryStr(c *app.RequestContext, key, bound string) string {
	if bound != "" {
		return bound
	}
	return string(c.Query(key))
}

// queryInt is queryStr for numeric parameters (0 = unset).
func queryInt(c *app.RequestContext, key string, bound int32) int32 {
	if bound != 0 {
		return bound
	}
	if n, err := strconv.Atoi(string(c.Query(key))); err == nil {
		return int32(n)
	}
	return 0
}

// bindReq binds and validates an IDL request; on failure the request is
// failed with 400 and ok=false (caller returns).
func bindReq(ctx context.Context, c *app.RequestContext, req any) bool {
	if err := c.BindAndValidate(req); err != nil {
		mw.Fail(ctx, c, ekiterrors.NewBadRequestError(err.Error()))
		return false
	}
	return true
}

// failBadRequest fails the request with a 400 carrying the caller-fixable
// (shape/validation) service error.
func failBadRequest(ctx context.Context, c *app.RequestContext, err error) {
	mw.Fail(ctx, c, ekiterrors.NewBadRequestError(err.Error()))
}

// errString lifts a literal rejection message into an error for failBadRequest.
func errString(msg string) error { return errors.New(msg) }

// failOn maps err onto sentinel (errors.Is) as a fixed HTTP failure and
// reports whether it did — the caller returns when true. The status derives
// from the repo's body-code scheme (code/100: 40401→404, 40901→409, …), the
// invariant every v1 code already follows.
func failOn(ctx context.Context, c *app.RequestContext, err, sentinel error, code int, msg string) bool {
	if err == nil || !errors.Is(err, sentinel) {
		return false
	}
	mw.Fail(ctx, c, ekiterrors.NewBizErrorWithStatus(code, code/100, msg))
	return true
}

// policySvcOr503 returns PolicySvc, failing closed with 50306 when unwired.
func policySvcOr503(ctx context.Context, c *app.RequestContext) *policymgmt.Service {
	if PolicySvc == nil {
		mw.Fail(ctx, c, ekiterrors.NewBizErrorWithStatus(50306, 503, "policy service not wired"))
		return nil
	}
	return PolicySvc
}

// querySvcOr503 returns QuerySvc, failing closed with 50304 when unwired.
func querySvcOr503(ctx context.Context, c *app.RequestContext) *query.Service {
	if QuerySvc == nil {
		mw.Fail(ctx, c, ekiterrors.NewBizErrorWithStatus(50304, 503, "query service not wired"))
		return nil
	}
	return QuerySvc
}

// incidentSvcOr503 returns IncidentSvc, failing closed with 50307 when
// unwired. withLink additionally requires LinkStore (the link/unlink handlers
// depend on both).
func incidentSvcOr503(ctx context.Context, c *app.RequestContext, withLink bool) *incident.Service {
	if IncidentSvc == nil || (withLink && LinkStore == nil) {
		mw.Fail(ctx, c, ekiterrors.NewBizErrorWithStatus(50307, 503, "incident service not wired"))
		return nil
	}
	return IncidentSvc
}

// ingestSvcOr503 returns Ingest, failing closed with 50300 when unwired.
func ingestSvcOr503(ctx context.Context, c *app.RequestContext) *ingest.Service {
	if Ingest == nil {
		mw.Fail(ctx, c, ekiterrors.NewBizErrorWithStatus(50300, 503, "ingest service not wired"))
		return nil
	}
	return Ingest
}

// historySvcOr503 returns HistorySvc, failing closed with 50309 when unwired.
func historySvcOr503(ctx context.Context, c *app.RequestContext) *history.Service {
	if HistorySvc == nil {
		mw.Fail(ctx, c, ekiterrors.NewBizErrorWithStatus(50309, 503, "history service not wired"))
		return nil
	}
	return HistorySvc
}

// metricsSvcOr503 returns MetricsQuery, failing closed with 50308 when
// unwired (never a half-working proxy).
func metricsSvcOr503(ctx context.Context, c *app.RequestContext) *metricsquery.Service {
	if MetricsQuery == nil {
		mw.Fail(ctx, c, ekiterrors.NewBizErrorWithStatus(50308, 503, "metrics backend not configured"))
		return nil
	}
	return MetricsQuery
}

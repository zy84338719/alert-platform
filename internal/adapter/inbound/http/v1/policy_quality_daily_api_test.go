package v1

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/ut"

	"github.com/example/alert-platform/internal/application/authn"
	"github.com/example/alert-platform/internal/application/quality"
)

// P12-008: daily query is policies:read, on-demand rollup is policies:write.
func TestPolicyQualityDailyAPI(t *testing.T) {
	SetAuthn(authn.NewService(&fakeAuthnStore{byID: map[string]*authn.Identity{
		"tok-admin":  {TenantID: "tenant-a", ActorID: "alice", Role: authn.RolePlatformAdmin},
		"tok-oncall": {TenantID: "tenant-a", ActorID: "bob", Role: authn.RoleOncall},
	}}))
	listCalls, rollupCalls := 0, 0
	SetPolicyDailyList(func(_ context.Context, tenantID string, from, to time.Time) ([]quality.DailyRow, error) {
		listCalls++
		return []quality.DailyRow{{TenantID: tenantID, Day: "2026-12-05", MTTASeconds: 60}}, nil
	})
	SetPolicyDailyRollup(func(_ context.Context, tenantID string, day time.Time) (*quality.DailyRow, error) {
		rollupCalls++
		return &quality.DailyRow{TenantID: tenantID, Day: day.Format("2006-01-02")}, nil
	})
	t.Cleanup(func() { SetAuthn(nil); SetPolicyDailyList(nil); SetPolicyDailyRollup(nil) })

	h := server.Default(server.WithHostPorts(":0"))
	h.GET("/policies/v1/quality/daily", ListQualityDaily)
	h.POST("/policies/v1/quality/rollup", RollupQualityDaily)
	do := func(method, path, token string) int {
		var opts []ut.Header
		if token != "" {
			opts = append(opts, ut.Header{Key: "Authorization", Value: "Bearer " + token})
		}
		return ut.PerformRequest(h.Engine, method, path, nil, opts...).Code
	}

	if code := do(http.MethodGet, "/policies/v1/quality/daily", ""); code != http.StatusUnauthorized {
		t.Fatalf("anonymous daily = %d, want 401", code)
	}
	if code := do(http.MethodGet, "/policies/v1/quality/daily?from=notadate", "tok-admin"); code != http.StatusBadRequest {
		t.Fatalf("bad date = %d, want 400", code)
	}
	if code := do(http.MethodGet, "/policies/v1/quality/daily?from=2026-12-01&to=2026-12-05", "tok-admin"); code != http.StatusOK {
		t.Fatalf("daily = %d, want 200", code)
	}
	// Rollup is a write operation.
	if code := do(http.MethodPost, "/policies/v1/quality/rollup?day=2026-12-05", "tok-oncall"); code != http.StatusForbidden {
		t.Fatalf("oncall rollup = %d, want 403", code)
	}
	if code := do(http.MethodPost, "/policies/v1/quality/rollup?day=2026-12-05", "tok-admin"); code != http.StatusOK {
		t.Fatalf("admin rollup = %d, want 200", code)
	}
	if listCalls != 1 || rollupCalls != 1 {
		t.Fatalf("calls list=%d rollup=%d, want 1/1", listCalls, rollupCalls)
	}
}

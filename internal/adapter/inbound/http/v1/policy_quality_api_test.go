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

// P12-009: the noise endpoint is policies:read-gated, validates the window and
// returns the report.
func TestPolicyQualityAPI(t *testing.T) {
	SetAuthn(authn.NewService(&fakeAuthnStore{byID: map[string]*authn.Identity{
		"tok-admin":  {TenantID: "tenant-a", ActorID: "alice", Role: authn.RolePlatformAdmin},
		"tok-oncall": {TenantID: "tenant-a", ActorID: "bob", Role: authn.RoleOncall},
	}}))
	calls := 0
	SetPolicyNoise(func(_ context.Context, tenantID string, from, to time.Time) (*quality.NoiseReport, error) {
		calls++
		if tenantID != "tenant-a" {
			t.Fatalf("tenant = %q", tenantID)
		}
		return &quality.NoiseReport{RuleVersion: quality.RuleVersion, AlertsFiring: 10, Incidents: 5}, nil
	})
	t.Cleanup(func() { SetAuthn(nil); SetPolicyNoise(nil) })

	h := server.Default(server.WithHostPorts(":0"))
	h.GET("/policies/v1/quality/noise", GetQualityNoise)
	get := func(path, token string) int {
		var opts []ut.Header
		if token != "" {
			opts = append(opts, ut.Header{Key: "Authorization", Value: "Bearer " + token})
		}
		return ut.PerformRequest(h.Engine, http.MethodGet, path, nil, opts...).Code
	}

	if code := get("/policies/v1/quality/noise", ""); code != http.StatusUnauthorized {
		t.Fatalf("anonymous = %d, want 401", code)
	}
	if code := get("/policies/v1/quality/noise", "tok-oncall"); code != http.StatusForbidden {
		t.Fatalf("oncall = %d, want 403", code)
	}
	if code := get("/policies/v1/quality/noise?from=nope", "tok-admin"); code != http.StatusBadRequest {
		t.Fatalf("bad from = %d, want 400", code)
	}
	if code := get("/policies/v1/quality/noise", "tok-admin"); code != http.StatusOK {
		t.Fatalf("valid = %d, want 200", code)
	}
	if calls != 1 {
		t.Fatalf("read calls = %d, want 1", calls)
	}
}

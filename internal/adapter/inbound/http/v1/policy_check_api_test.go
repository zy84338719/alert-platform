package v1

import (
	"context"
	"net/http"
	"testing"

	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/ut"

	"github.com/example/alert-platform/internal/application/authn"
	"github.com/example/alert-platform/internal/application/policycheck"
)

// P12-006: the validate endpoint is policies:read-gated and returns the report.
func TestPolicyCheckAPI(t *testing.T) {
	SetAuthn(authn.NewService(&fakeAuthnStore{byID: map[string]*authn.Identity{
		"tok-admin":  {TenantID: "tenant-a", ActorID: "alice", Role: authn.RolePlatformAdmin},
		"tok-oncall": {TenantID: "tenant-a", ActorID: "bob", Role: authn.RoleOncall},
	}}))
	var gotTenant string
	SetPolicyValidator(func(_ context.Context, tenantID string) (*policycheck.Report, error) {
		gotTenant = tenantID
		return &policycheck.Report{RuleVersion: policycheck.RuleVersion, Issues: []policycheck.Issue{}}, nil
	})
	t.Cleanup(func() { SetAuthn(nil); SetPolicyValidator(nil) })

	h := server.Default(server.WithHostPorts(":0"))
	h.GET("/policies/v1/validate", ValidatePolicies)

	if w := ut.PerformRequest(h.Engine, http.MethodGet, "/policies/v1/validate", nil); w.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous = %d, want 401", w.Code)
	}
	if w := ut.PerformRequest(h.Engine, http.MethodGet, "/policies/v1/validate", nil,
		ut.Header{Key: "Authorization", Value: "Bearer tok-oncall"}); w.Code != http.StatusForbidden {
		t.Fatalf("oncall = %d, want 403", w.Code)
	}
	w := ut.PerformRequest(h.Engine, http.MethodGet, "/policies/v1/validate", nil,
		ut.Header{Key: "Authorization", Value: "Bearer tok-admin"})
	if w.Code != http.StatusOK || gotTenant != "tenant-a" {
		t.Fatalf("admin = %d tenant=%q, want 200/tenant-a", w.Code, gotTenant)
	}
}

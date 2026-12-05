package v1

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/ut"

	"github.com/example/alert-platform/internal/application/authn"
	"github.com/example/alert-platform/internal/application/policysim"
)

// P12-005: the simulate endpoint is permission-gated, validates the window
// body and returns the report JSON.
func TestPolicySimAPI(t *testing.T) {
	SetAuthn(authn.NewService(&fakeAuthnStore{byID: map[string]*authn.Identity{
		"tok-admin":  {TenantID: "tenant-a", ActorID: "alice", Role: authn.RolePlatformAdmin},
		"tok-oncall": {TenantID: "tenant-a", ActorID: "bob", Role: authn.RoleOncall},
	}}))
	calls := 0
	SetPolicySimulator(func(_ context.Context, tenantID string, from, to time.Time, _ int) (*policysim.Report, error) {
		calls++
		if tenantID != "tenant-a" {
			t.Fatalf("tenant = %q, want token tenant", tenantID)
		}
		if !to.After(from) {
			return nil, errors.New("to must be after from")
		}
		return &policysim.Report{RuleVersion: policysim.RuleVersion, Evaluated: 1}, nil
	})
	t.Cleanup(func() { SetAuthn(nil); SetPolicySimulator(nil) })

	h := server.Default(server.WithHostPorts(":0"))
	h.POST("/policies/v1/simulate", SimulatePolicy)
	post := func(body, token string) int {
		var opts []ut.Header
		opts = append(opts, ut.Header{Key: "Content-Type", Value: "application/json"})
		if token != "" {
			opts = append(opts, ut.Header{Key: "Authorization", Value: "Bearer " + token})
		}
		w := ut.PerformRequest(h.Engine, http.MethodPost, "/policies/v1/simulate",
			&ut.Body{Body: strings.NewReader(body), Len: len(body)}, opts...)
		return w.Code
	}

	if code := post(`{}`, ""); code != http.StatusUnauthorized {
		t.Fatalf("anonymous = %d, want 401", code)
	}
	// oncall lacks policies:read.
	if code := post(`{}`, "tok-oncall"); code != http.StatusForbidden {
		t.Fatalf("oncall = %d, want 403", code)
	}
	if code := post(`{not json`, "tok-admin"); code != http.StatusBadRequest {
		t.Fatalf("bad json = %d, want 400", code)
	}
	if code := post(`{"from":"yesterday"}`, "tok-admin"); code != http.StatusBadRequest {
		t.Fatalf("bad time = %d, want 400", code)
	}
	// Service-side window error surfaces as 400.
	if code := post(`{"from":"2026-12-05T10:00:00Z","to":"2026-12-05T10:00:00Z"}`, "tok-admin"); code != http.StatusBadRequest {
		t.Fatalf("empty window = %d, want 400", code)
	}
	if code := post(`{"from":"2026-12-05T09:00:00Z","to":"2026-12-05T10:00:00Z"}`, "tok-admin"); code != http.StatusOK {
		t.Fatalf("valid = %d, want 200", code)
	}
	if calls != 2 { // the empty-window call reaches the service and errors; the valid one succeeds
		t.Fatalf("simulator calls = %d, want 2", calls)
	}
}

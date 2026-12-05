package v1

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/ut"

	"github.com/example/alert-platform/internal/application/authn"
	"github.com/example/alert-platform/internal/application/policymgmt"
	"github.com/example/alert-platform/internal/application/rollout"
)

// P12-007: rollout endpoints enforce policies:read/write, validate bodies and
// map a missing route to 404.
func TestPolicyRolloutAPI(t *testing.T) {
	SetAuthn(authn.NewService(&fakeAuthnStore{byID: map[string]*authn.Identity{
		"tok-admin":  {TenantID: "tenant-a", ActorID: "alice", Role: authn.RolePlatformAdmin},
		"tok-oncall": {TenantID: "tenant-a", ActorID: "bob", Role: authn.RoleOncall},
	}}))
	upserts, deletes := 0, 0
	SetRolloutHooks(
		func(_ context.Context, tenantID string) ([]rollout.Rollout, error) {
			return []rollout.Rollout{{TenantID: tenantID, PolicyID: "p1", Stage: rollout.StageShadow}}, nil
		},
		func(_ context.Context, actor string, ro *rollout.Rollout) (*rollout.Rollout, error) {
			if ro.PolicyID == "22222222-2222-2222-2222-222222222222" {
				return nil, policymgmt.ErrNotFound
			}
			upserts++
			ro.Version = 1
			return ro, nil
		},
		func(_ context.Context, _, _ string) error { deletes++; return nil },
		func(_ context.Context, tenantID, policyID string, _, _ time.Time) (*rollout.Preview, error) {
			return &rollout.Preview{PolicyID: policyID, Stage: rollout.StagePartial, Matched: 3, Selected: 1}, nil
		},
	)
	t.Cleanup(func() { SetAuthn(nil); SetRolloutHooks(nil, nil, nil, nil) })

	h := server.Default(server.WithHostPorts(":0"))
	h.GET("/policies/v1/rollouts", ListRollouts)
	h.POST("/policies/v1/rollouts", SetRollout)
	h.DELETE("/policies/v1/rollouts/:policy_id", DeleteRollout)
	h.GET("/policies/v1/rollouts/:policy_id/preview", PreviewRollout)
	do := func(method, path, token, body string) int {
		var opts []ut.Header
		opts = append(opts, ut.Header{Key: "Content-Type", Value: "application/json"})
		if token != "" {
			opts = append(opts, ut.Header{Key: "Authorization", Value: "Bearer " + token})
		}
		var b *ut.Body
		if body != "" {
			b = &ut.Body{Body: strings.NewReader(body), Len: len(body)}
		}
		return ut.PerformRequest(h.Engine, method, path, b, opts...).Code
	}
	const policyID = "11111111-1111-1111-1111-111111111111"

	if code := do(http.MethodGet, "/policies/v1/rollouts", "", ""); code != http.StatusUnauthorized {
		t.Fatalf("anonymous list = %d, want 401", code)
	}
	if code := do(http.MethodGet, "/policies/v1/rollouts", "tok-oncall", ""); code != http.StatusForbidden {
		t.Fatalf("oncall list = %d, want 403 (policies:read)", code)
	}
	if code := do(http.MethodPost, "/policies/v1/rollouts", "tok-oncall",
		`{"policy_id":"`+policyID+`","stage":"shadow"}`); code != http.StatusForbidden {
		t.Fatalf("oncall upsert = %d, want 403 (policies:write)", code)
	}
	if code := do(http.MethodPost, "/policies/v1/rollouts", "tok-admin", `{not json`); code != http.StatusBadRequest {
		t.Fatalf("bad json = %d, want 400", code)
	}
	if code := do(http.MethodPost, "/policies/v1/rollouts", "tok-admin",
		`{"policy_id":"nope","stage":"shadow"}`); code != http.StatusBadRequest {
		t.Fatalf("bad policy id = %d, want 400", code)
	}
	if code := do(http.MethodPost, "/policies/v1/rollouts", "tok-admin",
		`{"policy_id":"`+policyID+`","stage":"bogus"}`); code != http.StatusBadRequest {
		t.Fatalf("bad stage = %d, want 400", code)
	}
	if code := do(http.MethodPost, "/policies/v1/rollouts", "tok-admin",
		`{"policy_id":"22222222-2222-2222-2222-222222222222","stage":"shadow"}`); code != http.StatusNotFound {
		t.Fatalf("unknown route = %d, want 404", code)
	}
	if code := do(http.MethodPost, "/policies/v1/rollouts", "tok-admin",
		`{"policy_id":"`+policyID+`","stage":"partial","clusters":["c1"],"percent":50}`); code != http.StatusOK {
		t.Fatalf("valid upsert = %d, want 200", code)
	}
	if code := do(http.MethodGet, "/policies/v1/rollouts/"+policyID+"/preview", "tok-admin", ""); code != http.StatusOK {
		t.Fatalf("preview = %d, want 200", code)
	}
	if code := do(http.MethodDelete, "/policies/v1/rollouts/"+policyID, "tok-admin", ""); code != http.StatusOK {
		t.Fatalf("delete = %d, want 200", code)
	}
	if upserts != 1 || deletes != 1 {
		t.Fatalf("upserts=%d deletes=%d, want 1/1", upserts, deletes)
	}
}

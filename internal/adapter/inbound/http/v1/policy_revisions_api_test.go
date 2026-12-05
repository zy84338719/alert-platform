package v1

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/ut"

	"github.com/example/alert-platform/internal/application/authn"
)

// P12-004: the revision endpoint validates object_type/object_id, enforces the
// per-object permission (routes/silences = policies:read, channels =
// channels:read), and is tenant-scoped from the token.
func TestPolicyRevisionsAPI(t *testing.T) {
	SetAuthn(authn.NewService(&fakeAuthnStore{byID: map[string]*authn.Identity{
		"tok-admin":  {TenantID: "tenant-a", ActorID: "alice", Role: authn.RolePlatformAdmin},
		"tok-oncall": {TenantID: "tenant-a", ActorID: "bob", Role: authn.RoleOncall},
	}}))
	calls := 0
	var gotTenant, gotType, gotID string
	SetPolicyRevisionList(func(_ context.Context, tenantID, objectType, objectID string, _ int) ([]map[string]any, error) {
		calls++
		gotTenant, gotType, gotID = tenantID, objectType, objectID
		return []map[string]any{{"version": int64(1), "action": "create"}}, nil
	})
	t.Cleanup(func() { SetAuthn(nil); SetPolicyRevisionList(nil) })

	h := server.Default(server.WithHostPorts(":0"))
	h.GET("/policies/v1/revisions", ListPolicyRevisions)
	const objID = "11111111-1111-1111-1111-111111111111"

	get := func(path, token string) *ut.ResponseRecorder {
		var opts []ut.Header
		if token != "" {
			opts = append(opts, ut.Header{Key: "Authorization", Value: "Bearer " + token})
		}
		return ut.PerformRequest(h.Engine, http.MethodGet, path, nil, opts...)
	}

	// Unauthenticated (valid object_type so the auth layer is reached) → 401.
	if w := get("/policies/v1/revisions?object_type=route&object_id="+objID, ""); w.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous = %d, want 401", w.Code)
	}
	// Unknown object_type → 400.
	if w := get("/policies/v1/revisions?object_type=bogus&object_id="+objID, "tok-admin"); w.Code != http.StatusBadRequest {
		t.Fatalf("bogus object_type = %d, want 400", w.Code)
	}
	// Malformed object_id → 400.
	if w := get("/policies/v1/revisions?object_type=route&object_id=nope", "tok-admin"); w.Code != http.StatusBadRequest {
		t.Fatalf("bad object_id = %d, want 400", w.Code)
	}
	// route/silence need policies:read — oncall lacks it → 403.
	if w := get("/policies/v1/revisions?object_type=route&object_id="+objID, "tok-oncall"); w.Code != http.StatusForbidden {
		t.Fatalf("oncall route revisions = %d, want 403", w.Code)
	}
	// channels:read is enough for channel history → 200, tenant from token.
	w := get("/policies/v1/revisions?object_type=channel&object_id="+objID, "tok-oncall")
	if w.Code != http.StatusOK {
		t.Fatalf("oncall channel revisions = %d body=%s, want 200", w.Code, w.Body.String())
	}
	if calls != 1 || gotTenant != "tenant-a" || gotType != "channel" || gotID != objID {
		t.Fatalf("reader called=%d tenant=%q type=%q id=%q", calls, gotTenant, gotType, gotID)
	}
	if !strings.Contains(w.Body.String(), `"revisions"`) {
		t.Fatalf("response missing revisions: %s", w.Body.String())
	}
}

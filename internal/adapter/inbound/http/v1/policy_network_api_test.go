package v1

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/ut"

	"github.com/example/alert-platform/internal/application/authn"
	"github.com/example/alert-platform/internal/application/correlation"
)

// P12-002: the topology ingest endpoint parses the DeepFlow contract
// (fixtures-first), gates on policies:write and is tenant-scoped.
func TestNetworkRelationsAPI(t *testing.T) {
	SetAuthn(authn.NewService(&fakeAuthnStore{byID: map[string]*authn.Identity{
		"tok-admin":  {TenantID: "tenant-a", ActorID: "alice", Role: authn.RolePlatformAdmin},
		"tok-oncall": {TenantID: "tenant-a", ActorID: "bob", Role: authn.RoleOncall},
	}}))
	var gotTenant string
	var gotEdges []correlation.NetworkEdge
	SetNetworkRelationsIngest(func(_ context.Context, tenantID string, edges []correlation.NetworkEdge) error {
		gotTenant = tenantID
		gotEdges = edges
		return nil
	})
	t.Cleanup(func() { SetAuthn(nil); SetNetworkRelationsIngest(nil) })

	h := server.Default(server.WithHostPorts(":0"))
	RegisterNetworkRelationsAPI(h)
	body := `{"schema_version":"deepflow.network.v1","cluster_id":"c1","relations":[
		{"source_key":"pod-a","target_key":"pod-b","relation_type":"calls","protocol":"TCP","observed_at":"2026-12-08T00:00:00Z"}]}`
	post := func(payload, token string) int {
		return ut.PerformRequest(h.Engine, http.MethodPost, "/policies/v1/network-relations",
			&ut.Body{Body: strings.NewReader(payload), Len: len(payload)},
			ut.Header{Key: "Content-Type", Value: "application/json"},
			ut.Header{Key: "Authorization", Value: "Bearer " + token}).Code
	}

	if code := post(body, ""); code != http.StatusUnauthorized {
		t.Fatalf("anonymous = %d, want 401", code)
	}
	if code := post(body, "tok-oncall"); code != http.StatusForbidden {
		t.Fatalf("oncall = %d, want 403", code)
	}
	if code := post(`{"schema_version":"other"}`, "tok-admin"); code != http.StatusBadRequest {
		t.Fatalf("bad schema = %d, want 400", code)
	}
	if code := post(body, "tok-admin"); code != http.StatusOK {
		t.Fatalf("valid = %d, want 200", code)
	}
	if gotTenant != "tenant-a" || len(gotEdges) != 1 ||
		gotEdges[0].SrcUID != "pod-a" || gotEdges[0].DstUID != "pod-b" ||
		gotEdges[0].Relation != "calls" || gotEdges[0].Protocol != "TCP" {
		t.Fatalf("edges = %+v tenant = %q", gotEdges, gotTenant)
	}
}

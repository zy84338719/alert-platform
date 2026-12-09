package v1

import (
	"context"
	"net/http"
	"testing"

	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/ut"

	"github.com/example/alert-platform/internal/application/authn"
	"github.com/example/alert-platform/internal/application/ops"
)

// A limit ABOVE the cap must be CLAMPED to the cap, never silently dropped
// back to the default. The old code only accepted n <= cap, so "?limit=500"
// on /notifications/v1 answered with 50 rows and "?limit=1000" on /audit/v1
// answered with 100 — the caller believed it had asked for more than it got.
// Measured on the 43 cluster: notifications/v1?limit=500 -> 50 rows.
//
// Clamping matches /history/v1, which already caps its limit this way.

type limitProbeStore struct {
	limits []int
}

func (s *limitProbeStore) ListNotificationTasks(_ context.Context, _, _ string, limit int) ([]ops.NotificationTask, error) {
	s.limits = append(s.limits, limit)
	return nil, nil
}

func (s *limitProbeStore) ReportEdgeStatus(context.Context, string, string, int64, int64) error {
	return nil
}
func (s *limitProbeStore) ListEdgeStatus(context.Context, string) ([]ops.EdgeStatus, error) {
	return nil, nil
}
func (s *limitProbeStore) ReplayNotifyTask(context.Context, string, string) (bool, error) {
	return false, nil
}

func TestNotificationListLimitIsClamped(t *testing.T) {
	SetAuthn(authn.NewService(&fakeAuthnStore{byID: map[string]*authn.Identity{
		"tok-admin": {TenantID: "tenant-a", ActorID: "alice", Role: authn.RolePlatformAdmin},
	}}))
	store := &limitProbeStore{}
	SetOpsStore(store)
	t.Cleanup(func() { SetAuthn(nil); SetOpsStore(nil) })

	h := server.Default(server.WithHostPorts(":0"))
	RegisterPlatformAPI(h)

	get := func(query string) {
		t.Helper()
		w := ut.PerformRequest(h.Engine, http.MethodGet, "/notifications/v1"+query, nil,
			ut.Header{Key: "Authorization", Value: "Bearer tok-admin"})
		if w.Code != http.StatusOK {
			t.Fatalf("GET /notifications/v1%s = %d, want 200 (body=%s)", query, w.Code, w.Body.String())
		}
	}

	cases := []struct {
		query string
		want  int
	}{
		{"", 50},              // default
		{"?limit=100", 100},    // under the cap: honoured
		{"?limit=200", 200},    // exactly the cap: honoured
		{"?limit=500", 200},    // over the cap: CLAMPED (was 50)
		{"?limit=9999", 200},   // far over: CLAMPED (was 50)
		{"?limit=0", 50},       // invalid: default
		{"?limit=abc", 50},     // invalid: default
	}
	for _, c := range cases {
		store.limits = nil
		get(c.query)
		if len(store.limits) != 1 {
			t.Fatalf("%s: store called %d times", c.query, len(store.limits))
		}
		if store.limits[0] != c.want {
			t.Fatalf("%s: limit = %d, want %d", c.query, store.limits[0], c.want)
		}
	}
}

func TestAuditListLimitIsClamped(t *testing.T) {
	SetAuthn(authn.NewService(&fakeAuthnStore{byID: map[string]*authn.Identity{
		"tok-admin": {TenantID: "tenant-a", ActorID: "alice", Role: authn.RolePlatformAdmin},
	}}))
	var limits []int
	SetAuditList(func(_ context.Context, _ string, limit int) ([]map[string]any, error) {
		limits = append(limits, limit)
		return []map[string]any{}, nil
	})
	t.Cleanup(func() { SetAuthn(nil); SetAuditList(nil) })

	h := server.Default(server.WithHostPorts(":0"))
	RegisterAuditAPI(h)

	get := func(query string) {
		t.Helper()
		w := ut.PerformRequest(h.Engine, http.MethodGet, "/audit/v1"+query, nil,
			ut.Header{Key: "Authorization", Value: "Bearer tok-admin"})
		if w.Code != http.StatusOK {
			t.Fatalf("GET /audit/v1%s = %d, want 200 (body=%s)", query, w.Code, w.Body.String())
		}
	}

	cases := []struct {
		query string
		want  int
	}{
		{"", 100},            // default
		{"?limit=50", 50},    // under the cap: honoured
		{"?limit=500", 500},  // exactly the cap: honoured
		{"?limit=1000", 500}, // over the cap: CLAMPED (was 100)
		{"?limit=0", 100},    // invalid: default
	}
	for _, c := range cases {
		limits = nil
		get(c.query)
		if len(limits) != 1 {
			t.Fatalf("%s: store called %d times", c.query, len(limits))
		}
		if limits[0] != c.want {
			t.Fatalf("%s: limit = %d, want %d", c.query, limits[0], c.want)
		}
	}
}

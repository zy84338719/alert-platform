package platform

import (
	"context"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/ut"
	"github.com/oekit/concurrency/shedding"
)

// stubShedder records Allow calls and fails the first N non-cancelled Allows,
// standing in for the CPU-adaptive shedder (whose Little's-Law capacity
// estimate is an oekit-side, upstream-tested concern).
type stubShedder struct {
	dropFirst int64
	allows    atomic.Int64
}

func (s *stubShedder) Allow(ctx context.Context) (shedding.Promise, error) {
	s.allows.Add(1)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if s.dropFirst > 0 {
		s.dropFirst--
		return nil, shedding.ErrServiceOverloaded
	}
	return nopPromise{}, nil
}

type nopPromise struct{}

func (nopPromise) Pass() {}
func (nopPromise) Fail() {}

// P11 wiring: the gate drops work requests with 503/body 50300 when the
// shedder rejects, but probes and /metrics never reach the shedder — readiness
// must remain truthful and the overload must stay observable via /metrics
// exactly when it matters.
func TestShedGateExemptPathsAnd503(t *testing.T) {
	shed := &stubShedder{dropFirst: 1}
	gate := shedGate(&Config{SheddingEnabled: true}, shed)

	h := server.Default(server.WithHostPorts(":0"))
	h.Use(gate)
	h.GET("/readyz", func(ctx context.Context, c *app.RequestContext) { c.String(http.StatusOK, "ok") })
	h.GET("/metrics", func(ctx context.Context, c *app.RequestContext) { c.String(http.StatusOK, "metrics") })
	h.POST("/ingest/v1/events:batch", func(ctx context.Context, c *app.RequestContext) {
		c.String(http.StatusAccepted, "accepted")
	})

	// Exempt paths pass through even while the shedder would drop everything.
	for _, p := range []string{"/readyz", "/metrics"} {
		if w := ut.PerformRequest(h.Engine, http.MethodGet, p, nil); w.Code != http.StatusOK {
			t.Fatalf("%s hit the shedder while exempt: %d", p, w.Code)
		}
	}
	if shed.allows.Load() != 0 {
		t.Fatalf("exempt paths reached the shedder: %d allows", shed.allows.Load())
	}

	// First work request: shedder rejects → 503 + body code 50300.
	w := ut.PerformRequest(h.Engine, http.MethodPost, "/ingest/v1/events:batch", nil)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("rejected work request not mapped to 503: %d body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "50300") {
		t.Fatalf("shed response lacks body code 50300: %s", w.Body.String())
	}

	// Shedder recovers → work flows again.
	w = ut.PerformRequest(h.Engine, http.MethodPost, "/ingest/v1/events:batch", nil)
	if w.Code != http.StatusAccepted {
		t.Fatalf("work request shed after recovery: %d", w.Code)
	}
}

// Config face: disabled → no gate; enabled → gate.
func TestShedMiddlewareConfig(t *testing.T) {
	if shedMiddleware(&Config{}, ComponentAPI) != nil {
		t.Fatal("shedding gate built for disabled config")
	}
	if shedMiddleware(&Config{SheddingEnabled: true}, ComponentAPI) == nil {
		t.Fatal("shedding gate missing for enabled config")
	}
}

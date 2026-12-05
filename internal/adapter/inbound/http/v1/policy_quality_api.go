// Policy quality API (P12-009): GET /policies/v1/quality/noise compares the
// correlation outcome with the 1:1 baseline over the same window. Handwritten
// ops surface (IDL-ization is P12-010).
package v1

import (
	"context"
	"net/http"
	"time"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"

	"github.com/example/alert-platform/internal/application/authn"
	"github.com/example/alert-platform/internal/application/quality"
)

// PolicyNoise is bound by cmd wiring (quality.Service.Noise).
var PolicyNoise func(ctx context.Context, tenantID string, from, to time.Time) (*quality.NoiseReport, error)

// SetPolicyNoise binds the noise comparator.
func SetPolicyNoise(fn func(ctx context.Context, tenantID string, from, to time.Time) (*quality.NoiseReport, error)) {
	PolicyNoise = fn
}

// RegisterPolicyQualityAPI mounts the quality analytics endpoints.
func RegisterPolicyQualityAPI(h *server.Hertz) {
	h.GET("/policies/v1/quality/noise", func(ctx context.Context, c *app.RequestContext) {
		id, ok := requirePerm(ctx, c, authn.PermPoliciesRead)
		if !ok {
			return
		}
		if PolicyNoise == nil {
			c.JSON(http.StatusServiceUnavailable, map[string]string{"message": "quality analytics not wired"})
			return
		}
		parse := func(raw string) (time.Time, bool) {
			if raw == "" {
				return time.Time{}, true
			}
			t, err := time.Parse(time.RFC3339, raw)
			return t, err == nil
		}
		from, okF := parse(string(c.Query("from")))
		to, okT := parse(string(c.Query("to")))
		if !okF || !okT {
			c.JSON(http.StatusBadRequest, map[string]string{"message": "from/to must be RFC3339"})
			return
		}
		report, err := PolicyNoise(ctx, id.TenantID, from, to)
		if err != nil {
			c.JSON(http.StatusBadRequest, map[string]string{"message": err.Error()})
			return
		}
		c.JSON(http.StatusOK, report)
	})
}

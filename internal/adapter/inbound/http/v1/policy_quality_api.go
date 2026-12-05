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

// PolicyDailyList is bound by cmd wiring (quality.DailyService.Daily).
var PolicyDailyList func(ctx context.Context, tenantID string, from, to time.Time) ([]quality.DailyRow, error)

// SetPolicyDailyList binds the daily-rollup reader.
func SetPolicyDailyList(fn func(ctx context.Context, tenantID string, from, to time.Time) ([]quality.DailyRow, error)) {
	PolicyDailyList = fn
}

// PolicyDailyRollup is bound by cmd wiring (quality.DailyService.RollupDay).
var PolicyDailyRollup func(ctx context.Context, tenantID string, day time.Time) (*quality.DailyRow, error)

// SetPolicyDailyRollup binds the on-demand rollup.
func SetPolicyDailyRollup(fn func(ctx context.Context, tenantID string, day time.Time) (*quality.DailyRow, error)) {
	PolicyDailyRollup = fn
}

// parseDay accepts YYYY-MM-DD or RFC3339 (UTC date).
func parseDay(raw string) (time.Time, bool) {
	if raw == "" {
		return time.Time{}, true
	}
	if t, err := time.Parse("2006-01-02", raw); err == nil {
		return t.UTC(), true
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t.UTC().Truncate(24 * time.Hour), true
	}
	return time.Time{}, false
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

	// P12-008: persisted daily rollups (query) + on-demand rollup (write).
	h.GET("/policies/v1/quality/daily", func(ctx context.Context, c *app.RequestContext) {
		id, ok := requirePerm(ctx, c, authn.PermPoliciesRead)
		if !ok {
			return
		}
		if PolicyDailyList == nil {
			c.JSON(http.StatusServiceUnavailable, map[string]string{"message": "quality daily not wired"})
			return
		}
		from, okF := parseDay(string(c.Query("from")))
		to, okT := parseDay(string(c.Query("to")))
		if !okF || !okT {
			c.JSON(http.StatusBadRequest, map[string]string{"message": "from/to must be YYYY-MM-DD or RFC3339"})
			return
		}
		rows, err := PolicyDailyList(ctx, id.TenantID, from, to)
		if err != nil {
			c.JSON(http.StatusBadRequest, map[string]string{"message": err.Error()})
			return
		}
		if rows == nil {
			rows = []quality.DailyRow{}
		}
		c.JSON(http.StatusOK, map[string]any{"days": rows})
	})
	h.POST("/policies/v1/quality/rollup", func(ctx context.Context, c *app.RequestContext) {
		id, ok := requirePerm(ctx, c, authn.PermPoliciesWrite)
		if !ok {
			return
		}
		if PolicyDailyRollup == nil {
			c.JSON(http.StatusServiceUnavailable, map[string]string{"message": "quality rollup not wired"})
			return
		}
		day, okD := parseDay(string(c.Query("day")))
		if !okD {
			c.JSON(http.StatusBadRequest, map[string]string{"message": "day must be YYYY-MM-DD"})
			return
		}
		if day.IsZero() {
			day = time.Now().UTC().Add(-24 * time.Hour).Truncate(24 * time.Hour)
		}
		row, err := PolicyDailyRollup(ctx, id.TenantID, day)
		if err != nil {
			c.JSON(http.StatusBadRequest, map[string]string{"message": err.Error()})
			return
		}
		c.JSON(http.StatusOK, row)
	})
}

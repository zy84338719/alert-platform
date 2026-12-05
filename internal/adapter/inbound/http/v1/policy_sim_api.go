// Policy simulation API (P12-005): POST /policies/v1/simulate replays a
// historical event window under the CURRENT policies and returns the decision
// each event would get (zero side effects), plus the escalation preview at the
// window end. Handwritten ops surface (IDL-ization is P12-010), same envelope
// as the other /policies/v1 ops endpoints.
package v1

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"

	"github.com/example/alert-platform/internal/application/authn"
	"github.com/example/alert-platform/internal/application/policysim"
)

// PolicySimulator is bound by cmd wiring (policysim.Service.Simulate).
var PolicySimulator func(ctx context.Context, tenantID string, from, to time.Time, limit int) (*policysim.Report, error)

// SetPolicySimulator binds the simulator.
func SetPolicySimulator(fn func(ctx context.Context, tenantID string, from, to time.Time, limit int) (*policysim.Report, error)) {
	PolicySimulator = fn
}

// RegisterPolicySimAPI mounts POST /policies/v1/simulate.
func RegisterPolicySimAPI(h *server.Hertz) {
	h.POST("/policies/v1/simulate", func(ctx context.Context, c *app.RequestContext) {
		id, ok := requirePerm(ctx, c, authn.PermPoliciesRead)
		if !ok {
			return
		}
		if PolicySimulator == nil {
			c.JSON(http.StatusServiceUnavailable, map[string]string{"message": "policy simulator not wired"})
			return
		}
		var body struct {
			From  string `json:"from"` // RFC3339, default to-1h
			To    string `json:"to"`   // RFC3339, default now
			Limit int    `json:"limit"`
		}
		if raw, _ := c.Body(); len(raw) > 0 {
			if err := json.Unmarshal(raw, &body); err != nil {
				c.JSON(http.StatusBadRequest, map[string]string{"message": "invalid JSON body"})
				return
			}
		}
		parse := func(raw string) (time.Time, bool) {
			if raw == "" {
				return time.Time{}, true
			}
			t, err := time.Parse(time.RFC3339, raw)
			return t, err == nil
		}
		from, okF := parse(body.From)
		to, okT := parse(body.To)
		if !okF || !okT {
			c.JSON(http.StatusBadRequest, map[string]string{"message": "from/to must be RFC3339"})
			return
		}
		report, err := PolicySimulator(ctx, id.TenantID, from, to, body.Limit)
		if err != nil {
			c.JSON(http.StatusBadRequest, map[string]string{"message": err.Error()})
			return
		}
		c.JSON(http.StatusOK, report)
	})
}

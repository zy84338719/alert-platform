// Policy rollout API (P12-007): create/update the gate for a route
// (shadow → partial → full), list gates, delete (promote) and preview the
// affected surface. Rollback = a stage change back to shadow, so the
// previously active route keeps delivering and existing notifications are
// never disturbed. Handwritten ops surface (IDL-ization is P12-010).
package v1

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/google/uuid"

	"github.com/example/alert-platform/internal/application/authn"
	"github.com/example/alert-platform/internal/application/policymgmt"
	"github.com/example/alert-platform/internal/application/rollout"
)

// Rollout hooks bound by cmd wiring (postgres.PolicyStore).
var (
	RolloutList    func(ctx context.Context, tenantID string) ([]rollout.Rollout, error)
	RolloutUpsert  func(ctx context.Context, actor string, ro *rollout.Rollout) (*rollout.Rollout, error)
	RolloutDelete  func(ctx context.Context, tenantID, policyID string) error
	RolloutPreview func(ctx context.Context, tenantID, policyID string, from, to time.Time) (*rollout.Preview, error)
)

// SetRolloutHooks binds the rollout store methods.
func SetRolloutHooks(
	list func(ctx context.Context, tenantID string) ([]rollout.Rollout, error),
	upsert func(ctx context.Context, actor string, ro *rollout.Rollout) (*rollout.Rollout, error),
	del func(ctx context.Context, tenantID, policyID string) error,
	preview func(ctx context.Context, tenantID, policyID string, from, to time.Time) (*rollout.Preview, error),
) {
	RolloutList, RolloutUpsert, RolloutDelete, RolloutPreview = list, upsert, del, preview
}

// RegisterPolicyRolloutAPI mounts the rollout endpoints.
func RegisterPolicyRolloutAPI(h *server.Hertz) {
	h.GET("/policies/v1/rollouts", func(ctx context.Context, c *app.RequestContext) {
		id, ok := requirePerm(ctx, c, authn.PermPoliciesRead)
		if !ok {
			return
		}
		if RolloutList == nil {
			c.JSON(http.StatusServiceUnavailable, map[string]string{"message": "rollouts not wired"})
			return
		}
		rows, err := RolloutList(ctx, id.TenantID)
		if err != nil {
			c.JSON(http.StatusInternalServerError, map[string]string{"message": err.Error()})
			return
		}
		if rows == nil {
			rows = []rollout.Rollout{}
		}
		c.JSON(http.StatusOK, map[string]any{"rollouts": rows})
	})

	h.POST("/policies/v1/rollouts", func(ctx context.Context, c *app.RequestContext) {
		id, ok := requirePerm(ctx, c, authn.PermPoliciesWrite)
		if !ok {
			return
		}
		if RolloutUpsert == nil {
			c.JSON(http.StatusServiceUnavailable, map[string]string{"message": "rollouts not wired"})
			return
		}
		var body struct {
			PolicyID string   `json:"policy_id"`
			Stage    string   `json:"stage"`
			Clusters []string `json:"clusters"`
			Sources  []string `json:"sources"`
			Percent  int      `json:"percent"`
		}
		if raw, _ := c.Body(); len(raw) > 0 {
			if err := json.Unmarshal(raw, &body); err != nil {
				c.JSON(http.StatusBadRequest, map[string]string{"message": "invalid JSON body"})
				return
			}
		}
		if _, err := uuid.Parse(body.PolicyID); err != nil {
			c.JSON(http.StatusBadRequest, map[string]string{"message": "policy_id must be a UUID"})
			return
		}
		ro := &rollout.Rollout{
			TenantID: id.TenantID, PolicyID: body.PolicyID, Stage: body.Stage,
			Clusters: body.Clusters, Sources: body.Sources, Percent: body.Percent,
		}
		if err := rollout.Validate(*ro); err != nil {
			c.JSON(http.StatusBadRequest, map[string]string{"message": err.Error()})
			return
		}
		saved, err := RolloutUpsert(ctx, id.ActorID, ro)
		if errors.Is(err, policymgmt.ErrNotFound) {
			c.JSON(http.StatusNotFound, map[string]string{"message": "route policy not found"})
			return
		}
		if err != nil {
			c.JSON(http.StatusBadRequest, map[string]string{"message": err.Error()})
			return
		}
		audit(ctx, id.TenantID, id.ActorID, "policy.rollout_set", "policy", body.PolicyID,
			map[string]any{"stage": body.Stage, "clusters": body.Clusters, "sources": body.Sources, "percent": body.Percent})
		c.JSON(http.StatusOK, saved)
	})

	h.DELETE("/policies/v1/rollouts/:policy_id", func(ctx context.Context, c *app.RequestContext) {
		id, ok := requirePerm(ctx, c, authn.PermPoliciesWrite)
		if !ok {
			return
		}
		if RolloutDelete == nil {
			c.JSON(http.StatusServiceUnavailable, map[string]string{"message": "rollouts not wired"})
			return
		}
		policyID := c.Param("policy_id")
		if err := RolloutDelete(ctx, id.TenantID, policyID); errors.Is(err, policymgmt.ErrNotFound) {
			c.JSON(http.StatusNotFound, map[string]string{"message": "rollout not found"})
			return
		} else if err != nil {
			c.JSON(http.StatusInternalServerError, map[string]string{"message": err.Error()})
			return
		}
		audit(ctx, id.TenantID, id.ActorID, "policy.rollout_clear", "policy", policyID, nil)
		c.JSON(http.StatusOK, map[string]string{"status": "cleared"})
	})

	h.GET("/policies/v1/rollouts/:policy_id/preview", func(ctx context.Context, c *app.RequestContext) {
		id, ok := requirePerm(ctx, c, authn.PermPoliciesRead)
		if !ok {
			return
		}
		if RolloutPreview == nil {
			c.JSON(http.StatusServiceUnavailable, map[string]string{"message": "rollouts not wired"})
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
		pv, err := RolloutPreview(ctx, id.TenantID, c.Param("policy_id"), from, to)
		if errors.Is(err, policymgmt.ErrNotFound) {
			c.JSON(http.StatusNotFound, map[string]string{"message": "rollout not found"})
			return
		}
		if err != nil {
			c.JSON(http.StatusBadRequest, map[string]string{"message": err.Error()})
			return
		}
		c.JSON(http.StatusOK, pv)
	})
}

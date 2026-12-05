// Policy revision API (P12-004): GET /policies/v1/revisions?object_type=&
// object_id=&limit= returns one policy object's version history (snapshot +
// field-level diff + actor), newest first. Handwritten ops surface (map-shaped
// response; the governance IDL-ization is P12-010), same pattern as /audit/v1.
package v1

import (
	"context"
	"net/http"
	"strconv"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/google/uuid"

	"github.com/example/alert-platform/internal/application/authn"
)

// PolicyRevisionList is bound by cmd wiring (postgres.PolicyStore.PolicyRevisions).
var PolicyRevisionList func(ctx context.Context, tenantID, objectType, objectID string, limit int) ([]map[string]any, error)

// SetPolicyRevisionList binds the revision reader.
func SetPolicyRevisionList(fn func(ctx context.Context, tenantID, objectType, objectID string, limit int) ([]map[string]any, error)) {
	PolicyRevisionList = fn
}

// RegisterPolicyRevisionsAPI mounts GET /policies/v1/revisions.
func RegisterPolicyRevisionsAPI(h *server.Hertz) {
	h.GET("/policies/v1/revisions", func(ctx context.Context, c *app.RequestContext) {
		objectType := string(c.Query("object_type"))
		var perm string
		switch objectType {
		case "route", "silence":
			perm = authn.PermPoliciesRead
		case "channel":
			perm = authn.PermChannelsRead
		default:
			c.JSON(http.StatusBadRequest, map[string]string{"message": "object_type must be route|silence|channel"})
			return
		}
		id, ok := requirePerm(ctx, c, perm)
		if !ok {
			return
		}
		objectID := string(c.Query("object_id"))
		if _, err := uuid.Parse(objectID); err != nil {
			c.JSON(http.StatusBadRequest, map[string]string{"message": "object_id must be a UUID"})
			return
		}
		limit := 50
		if v := string(c.Query("limit")); v != "" {
			if n, err := strconv.Atoi(v); err == nil && n > 0 {
				limit = n // the store clamps to 200
			}
		}
		if PolicyRevisionList == nil {
			c.JSON(http.StatusServiceUnavailable, map[string]string{"message": "policy revisions not wired"})
			return
		}
		rows, err := PolicyRevisionList(ctx, id.TenantID, objectType, objectID, limit)
		if err != nil {
			c.JSON(http.StatusInternalServerError, map[string]string{"message": err.Error()})
			return
		}
		c.JSON(http.StatusOK, map[string]any{"revisions": rows})
	})
}

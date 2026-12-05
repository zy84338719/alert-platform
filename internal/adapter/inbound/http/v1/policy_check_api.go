// Policy validation API (P12-006): GET /policies/v1/validate runs the batch
// linter (matcher syntax, channel references, duplicate routes, silence/route
// overlaps, over-long silences) and returns located findings. Handwritten ops
// surface (IDL-ization is P12-010), same envelope as the other /policies/v1
// ops endpoints.
package v1

import (
	"context"
	"net/http"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"

	"github.com/example/alert-platform/internal/application/authn"
	"github.com/example/alert-platform/internal/application/policycheck"
)

// PolicyValidator is bound by cmd wiring (policycheck.Service.Validate).
var PolicyValidator func(ctx context.Context, tenantID string) (*policycheck.Report, error)

// SetPolicyValidator binds the linter.
func SetPolicyValidator(fn func(ctx context.Context, tenantID string) (*policycheck.Report, error)) {
	PolicyValidator = fn
}

// RegisterPolicyCheckAPI mounts GET /policies/v1/validate.
func RegisterPolicyCheckAPI(h *server.Hertz) {
	h.GET("/policies/v1/validate", func(ctx context.Context, c *app.RequestContext) {
		id, ok := requirePerm(ctx, c, authn.PermPoliciesRead)
		if !ok {
			return
		}
		if PolicyValidator == nil {
			c.JSON(http.StatusServiceUnavailable, map[string]string{"message": "policy validator not wired"})
			return
		}
		report, err := PolicyValidator(ctx, id.TenantID)
		if err != nil {
			c.JSON(http.StatusInternalServerError, map[string]string{"message": err.Error()})
			return
		}
		c.JSON(http.StatusOK, report)
	})
}

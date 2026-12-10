// Network relations ingest API (P12-002): POST /policies/v1/network-relations
// accepts a DeepFlow topology payload (the fixtures contract, parsed by
// translate.DeepFlowNetworkRelations) and records it as correlation evidence
// edges. Tenant comes from the token; every edge is tenant+cluster scoped.
// This is the production entry point for ARC-002 联调 — point the topology
// puller (or a manual fixture load) at this endpoint.
//
// Handwritten ops surface (IDL-ization wave 2 candidate), same envelope as the
// other /policies/v1 ops endpoints.
package v1

import (
	"context"
	"net/http"
	"time"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"

	"github.com/example/alert-platform/internal/adapter/translate"
	"github.com/example/alert-platform/internal/application/authn"
	"github.com/example/alert-platform/internal/application/correlation"
)

// NetworkRelationsIngest is bound by cmd wiring (postgres.Store.UpsertNetworkRelations).
var NetworkRelationsIngest func(ctx context.Context, tenantID string, edges []correlation.NetworkEdge) error

// SetNetworkRelationsIngest binds the topology writer.
func SetNetworkRelationsIngest(fn func(ctx context.Context, tenantID string, edges []correlation.NetworkEdge) error) {
	NetworkRelationsIngest = fn
}

// RegisterNetworkRelationsAPI mounts POST /policies/v1/network-relations.
func RegisterNetworkRelationsAPI(h *server.Hertz) {
	h.POST("/policies/v1/network-relations", func(ctx context.Context, c *app.RequestContext) {
		id, ok := requirePerm(ctx, c, authn.PermPoliciesWrite)
		if !ok {
			return
		}
		if NetworkRelationsIngest == nil {
			c.JSON(http.StatusServiceUnavailable, map[string]string{"message": "network relations not wired"})
			return
		}
		raw, _ := c.Body()
		edges, err := translate.DeepFlowNetworkRelations(raw, time.Now())
		if err != nil {
			c.JSON(http.StatusBadRequest, map[string]string{"message": err.Error()})
			return
		}
		if err := NetworkRelationsIngest(ctx, id.TenantID, edges); err != nil {
			c.JSON(http.StatusInternalServerError, map[string]string{"message": err.Error()})
			return
		}
		audit(ctx, id.TenantID, id.ActorID, "network_relations.ingest", "cluster",
			edges[0].ClusterID, map[string]any{"edges": len(edges)})
		c.JSON(http.StatusOK, map[string]any{"ingested": len(edges)})
	})
}

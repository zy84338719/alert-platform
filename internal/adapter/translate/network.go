// network.go parses DeepFlow topology payloads into correlation network edges
// (P12-002, fixtures-first). The live DeepFlow topology source (ARC-002) will
// pull JSON in exactly this shape and feed Store.UpsertNetworkRelations.
package translate

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/example/alert-platform/internal/application/correlation"
)

// deepFlowNetworkSchema is the accepted payload contract.
const deepFlowNetworkSchema = "deepflow.network.v1"

// DeepFlowNetworkRelations parses one topology payload. strict: unknown
// schema_version, empty endpoints or unparsable observed_at are errors (a
// malformed topology batch must not silently degrade correlation).
func DeepFlowNetworkRelations(body []byte, now time.Time) ([]correlation.NetworkEdge, error) {
	if now.IsZero() {
		now = time.Now()
	}
	var payload struct {
		SchemaVersion string `json:"schema_version"`
		ClusterID     string `json:"cluster_id"`
		Relations     []struct {
			SourceKey    string `json:"source_key"`
			TargetKey    string `json:"target_key"`
			RelationType string `json:"relation_type"`
			Protocol     string `json:"protocol"`
			ObservedAt   string `json:"observed_at"`
		} `json:"relations"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, fmt.Errorf("deepflow network payload: %w", err)
	}
	if payload.SchemaVersion != deepFlowNetworkSchema {
		return nil, fmt.Errorf("unsupported schema_version %q (want %s)", payload.SchemaVersion, deepFlowNetworkSchema)
	}
	if payload.ClusterID == "" {
		return nil, fmt.Errorf("network payload: cluster_id is required")
	}
	out := make([]correlation.NetworkEdge, 0, len(payload.Relations))
	for i, r := range payload.Relations {
		if r.SourceKey == "" || r.TargetKey == "" {
			return nil, fmt.Errorf("relation %d: source_key and target_key are required", i)
		}
		relation := r.RelationType
		if relation == "" {
			relation = "relates"
		}
		observed := now
		if r.ObservedAt != "" {
			t, err := time.Parse(time.RFC3339, r.ObservedAt)
			if err != nil {
				return nil, fmt.Errorf("relation %d: observed_at must be RFC3339: %w", i, err)
			}
			observed = t
		}
		out = append(out, correlation.NetworkEdge{
			ClusterID: payload.ClusterID, SrcUID: r.SourceKey, DstUID: r.TargetKey,
			Relation: relation, Protocol: r.Protocol, LastSeen: observed,
		})
	}
	return out, nil
}

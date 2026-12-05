package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/example/alert-platform/internal/application/correlation"
)

// UpsertNetworkRelations records DeepFlow topology edges (P12-002). first_seen
// keeps the earliest observation; last_seen only moves forward. The live
// topology source (DeepFlow API pull) lands with ARC-002 — this port is what it
// will call.
func (s *Store) UpsertNetworkRelations(ctx context.Context, tenantID string, edges []correlation.NetworkEdge) error {
	if len(edges) == 0 {
		return nil
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, e := range edges {
		if e.ClusterID == "" || e.SrcUID == "" || e.DstUID == "" {
			return fmt.Errorf("network relation needs cluster_id, src_uid and dst_uid")
		}
		if e.Relation == "" {
			e.Relation = "relates"
		}
		lastSeen := e.LastSeen
		if lastSeen.IsZero() {
			lastSeen = time.Now()
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO network_relations
				(tenant_id, cluster_id, src_uid, dst_uid, relation, protocol, last_seen)
			VALUES ($1,$2,$3,$4,$5,$6,$7)
			ON CONFLICT (tenant_id, cluster_id, src_uid, dst_uid, relation) DO UPDATE SET
				protocol=EXCLUDED.protocol,
				last_seen=GREATEST(network_relations.last_seen, EXCLUDED.last_seen)`,
			tenantID, e.ClusterID, e.SrcUID, e.DstUID, e.Relation, e.Protocol, lastSeen); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// NetworkEdges returns the tenant's topology edges observed within the TTL,
// deterministically ordered. Correlation consumes them as evidence (P12-002).
func (s *Store) NetworkEdges(ctx context.Context, tenantID string, within time.Duration) ([]correlation.NetworkEdge, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT cluster_id, src_uid, dst_uid, relation, protocol, last_seen
		FROM network_relations
		WHERE tenant_id=$1 AND last_seen >= now() - $2::bigint * interval '1 second'
		ORDER BY cluster_id, src_uid, dst_uid, relation`,
		tenantID, secondsOf(within))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []correlation.NetworkEdge
	for rows.Next() {
		var e correlation.NetworkEdge
		if err := rows.Scan(&e.ClusterID, &e.SrcUID, &e.DstUID, &e.Relation, &e.Protocol, &e.LastSeen); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

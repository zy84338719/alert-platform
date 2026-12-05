-- 0021 (P12-002): DeepFlow network-topology evidence edges. One row per
-- observed directed relation between two entity UIDs (cluster scoped).
-- Correlation consumes edges younger than TopologyTTL as evidence; the real
-- DeepFlow topology source lands with ARC-002 (fixtures-first contract now).
BEGIN;

CREATE TABLE IF NOT EXISTS network_relations (
    tenant_id UUID NOT NULL,
    cluster_id TEXT NOT NULL,
    src_uid TEXT NOT NULL,
    dst_uid TEXT NOT NULL,
    relation TEXT NOT NULL,
    protocol TEXT NOT NULL DEFAULT '',
    first_seen TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen TIMESTAMPTZ NOT NULL DEFAULT now(),
    source_id UUID,
    PRIMARY KEY (tenant_id, cluster_id, src_uid, dst_uid, relation)
);

CREATE INDEX IF NOT EXISTS idx_network_relations_dst
    ON network_relations(tenant_id, cluster_id, dst_uid);
CREATE INDEX IF NOT EXISTS idx_network_relations_seen
    ON network_relations(tenant_id, last_seen DESC);

COMMIT;

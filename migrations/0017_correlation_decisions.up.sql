-- 0017 (P12-003): correlation decision ledger. Every auto/manual correlation
-- stores WHY (evidence tokens), by WHOM and under WHICH rule version, plus the
-- alert's original incident so an unlink can split it back (reversible).
--
--   decision        — 'merged' while the link exists, 'unlinked' after a split;
--                     only 'merged' rows are active.
--   original_incident_id — the alert's own solo incident that AutoLink retired
--                     (close_reason='auto_merged'); unlink reopens + relinks it.
--   evidence        — the graph evidence tokens (auto) or [] (manual).
--   resolved_*      — who split the link and why.
BEGIN;

CREATE TABLE IF NOT EXISTS correlation_decisions (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL,
    incident_id UUID NOT NULL,
    alert_instance_id UUID NOT NULL,
    original_incident_id UUID,
    relation_type TEXT NOT NULL,
    rule_version TEXT NOT NULL,
    evidence JSONB NOT NULL DEFAULT '[]'::jsonb,
    reason TEXT NOT NULL DEFAULT '',
    decision TEXT NOT NULL DEFAULT 'merged',
    decided_by TEXT NOT NULL DEFAULT 'system',
    decided_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_by TEXT,
    resolved_at TIMESTAMPTZ,
    resolve_reason TEXT,
    CONSTRAINT correlation_decision_state_ck CHECK (decision IN ('merged','unlinked'))
);

-- One ACTIVE decision per (incident, alert): relinking after a split inserts a
-- new row while the old one stays as history.
CREATE UNIQUE INDEX IF NOT EXISTS uq_correlation_decision_active
    ON correlation_decisions(incident_id, alert_instance_id) WHERE decision = 'merged';
CREATE INDEX IF NOT EXISTS idx_correlation_decisions_instance
    ON correlation_decisions(tenant_id, alert_instance_id);
CREATE INDEX IF NOT EXISTS idx_correlation_decisions_incident
    ON correlation_decisions(tenant_id, incident_id, decided_at DESC);

COMMIT;
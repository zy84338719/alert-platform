-- 0019 (P12-008): daily alert-quality rollup. One idempotent row per
-- tenant-day, computed from alert_transitions / notification_outbox /
-- incidents(+ack audit). Rates and averages are stored so dashboards read a
-- narrow table instead of scanning history.
BEGIN;

CREATE TABLE IF NOT EXISTS quality_daily (
    tenant_id UUID NOT NULL,
    day DATE NOT NULL,
    rule_version TEXT NOT NULL,
    firing_transitions INT NOT NULL DEFAULT 0,
    distinct_fingerprints INT NOT NULL DEFAULT 0,
    repeat_rate DOUBLE PRECISION NOT NULL DEFAULT 0,
    incidents_created INT NOT NULL DEFAULT 0,
    incidents_acked INT NOT NULL DEFAULT 0,
    unacked_rate DOUBLE PRECISION NOT NULL DEFAULT 0,
    mtta_seconds BIGINT NOT NULL DEFAULT 0,
    incidents_closed INT NOT NULL DEFAULT 0,
    mttr_seconds BIGINT NOT NULL DEFAULT 0,
    notifications_total INT NOT NULL DEFAULT 0,
    notifications_suppressed INT NOT NULL DEFAULT 0,
    suppress_rate DOUBLE PRECISION NOT NULL DEFAULT 0,
    false_positive_rate DOUBLE PRECISION NOT NULL DEFAULT 0,
    computed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, day)
);

COMMIT;

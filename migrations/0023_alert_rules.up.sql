-- 0023 (P13 治理/规则配置): platform-side metric alert rules.
--
-- A rule is a threshold over ONE whitelisted metric-center metric. The worker
-- evaluates it against Prometheus and feeds the verdict back through the normal
-- ingest pipeline, so a rule hit becomes an ordinary alert (receipts dedupe,
-- correlation, incidents, notifications all unchanged). PromQL is never
-- accepted from the API — the expression stays server-side in the metrics
-- catalog whitelist (P10-006/P9-MC-01).
BEGIN;

CREATE TABLE IF NOT EXISTS alert_rules (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL,
    name TEXT NOT NULL,
    metric TEXT NOT NULL,
    comparator TEXT NOT NULL,
    threshold DOUBLE PRECISION NOT NULL,
    for_seconds INT NOT NULL DEFAULT 60,
    severity TEXT NOT NULL,
    namespace TEXT NOT NULL DEFAULT '',
    cluster_id TEXT NOT NULL DEFAULT '',
    source_id UUID NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    version BIGINT NOT NULL DEFAULT 1,
    CONSTRAINT alert_rules_comparator_ck CHECK (comparator IN ('gt','ge','lt','le')),
    CONSTRAINT alert_rules_severity_ck CHECK (severity IN ('CRITICAL','ERROR','WARNING','INFO')),
    UNIQUE (tenant_id, name)
);

CREATE INDEX IF NOT EXISTS idx_alert_rules_enabled ON alert_rules(enabled) WHERE enabled;

COMMIT;

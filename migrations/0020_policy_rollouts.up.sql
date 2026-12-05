-- 0020 (P12-007): policy rollout gate. A route can be gated to shadow
-- (observe only, audit the would-be decision), partial (selector + stable
-- percent bucket over the alert fingerprint) or full. Rollback is a stage
-- change (shadow) — the previous route keeps delivering, so existing
-- notifications are never disturbed during a rollout.
BEGIN;

CREATE TABLE IF NOT EXISTS policy_rollouts (
    tenant_id UUID NOT NULL,
    policy_id UUID NOT NULL,
    stage TEXT NOT NULL,
    clusters TEXT[] NOT NULL DEFAULT '{}',
    sources UUID[] NOT NULL DEFAULT '{}',
    percent INT NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 1,
    actor TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, policy_id),
    CONSTRAINT policy_rollout_stage_ck CHECK (stage IN ('shadow','partial','full')),
    CONSTRAINT policy_rollout_percent_ck CHECK (percent BETWEEN 0 AND 100)
);

COMMIT;

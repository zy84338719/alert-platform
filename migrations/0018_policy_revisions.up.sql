-- 0018 (P12-004): policy revision ledger. Every route/silence/channel mutation
-- writes one row: the FULL snapshot after the change (secrets redacted), a
-- field-level diff, the actor and a per-object version sequence. Routes stay
-- immutable (policy_versions); this ledger makes silences/channels and the
-- enable/revoke transitions equally auditable and replayable.
--
--   object_type — route | silence | channel
--   version     — per (tenant, object) revision sequence 1,2,3…
--   action      — create | enable | disable | revoke
--   snapshot    — object state AFTER the change (channel secrets as "[set]")
--   diff        — {"field": {"from": …, "to": …}}
BEGIN;

CREATE TABLE IF NOT EXISTS policy_revisions (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL,
    object_type TEXT NOT NULL,
    object_id UUID NOT NULL,
    version BIGINT NOT NULL,
    action TEXT NOT NULL,
    snapshot JSONB NOT NULL DEFAULT '{}'::jsonb,
    diff JSONB NOT NULL DEFAULT '{}'::jsonb,
    actor TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT policy_revision_type_ck CHECK (object_type IN ('route','silence','channel')),
    CONSTRAINT policy_revision_action_ck CHECK (action IN ('create','enable','disable','revoke'))
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_policy_revision_version
    ON policy_revisions(tenant_id, object_type, object_id, version);
CREATE INDEX IF NOT EXISTS idx_policy_revisions_object
    ON policy_revisions(tenant_id, object_type, object_id, version DESC);

COMMIT;
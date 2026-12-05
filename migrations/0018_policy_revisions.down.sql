-- 0018 down: drop the policy revision ledger.
BEGIN;
DROP TABLE IF EXISTS policy_revisions;
COMMIT;
-- 0020 down: drop the rollout gate.
BEGIN;
DROP TABLE IF EXISTS policy_rollouts;
COMMIT;

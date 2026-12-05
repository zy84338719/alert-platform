-- 0017 down: drop the correlation decision ledger.
BEGIN;
DROP TABLE IF EXISTS correlation_decisions;
COMMIT;
-- 0019 down: drop the quality rollup table.
BEGIN;
DROP TABLE IF EXISTS quality_daily;
COMMIT;

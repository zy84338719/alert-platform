-- 0023 down: drop platform-side metric alert rules.
BEGIN;
DROP TABLE IF EXISTS alert_rules;
COMMIT;

-- 0022 down: drop the correlation lookup index.
BEGIN;
DROP INDEX IF EXISTS idx_incident_alerts_instance;
COMMIT;

-- 0022 (P11 capacity): support correlation lookups by alert_instance_id.
--
-- incident_alerts only had its (incident_id, alert_instance_id) primary key, so
-- every lookup BY INSTANCE was a sequential scan of the whole table. The
-- correlation pass reads it per firing alert (CorrelationNodes: current incident
-- of the alert + "is my incident solo"), which degenerates to O(n^2) work:
-- measured 37.2s at 34k instances/34k links (EXPLAIN ANALYZE), i.e. far above
-- the 5s pg_statement_timeout, so "correlation pass failed ... SQLSTATE 57014"
-- fired on every 30s tick under load and auto-correlation silently stopped
-- exactly when alert volume was highest (issue #9 / P11).
--
-- tenant_id rides along as a payload column: CorrelationNodes filters
-- (alert_instance_id, tenant_id), so this index also serves as a covering read.
BEGIN;

CREATE INDEX IF NOT EXISTS idx_incident_alerts_instance
    ON incident_alerts(alert_instance_id, tenant_id);

COMMIT;

package postgres

import (
	"context"
	"time"

	"github.com/example/alert-platform/internal/application/quality"
)

// CountFiringAlerts counts distinct alert instances that entered firing inside
// the window (one firing transition per episode).
func (s *QueryStore) CountFiringAlerts(ctx context.Context, tenantID string, from, to time.Time) (int, error) {
	var n int
	err := s.pool.QueryRow(ctx, `
		SELECT count(DISTINCT alert_instance_id) FROM alert_transitions
		WHERE tenant_id=$1 AND to_state='firing'
		  AND transition_at >= $2 AND transition_at < $3`, tenantID, from, to).Scan(&n)
	return n, err
}

// CountIncidentsWithFiring counts distinct incidents that hold at least one
// alert which entered firing inside the window (correlation's current shape).
func (s *QueryStore) CountIncidentsWithFiring(ctx context.Context, tenantID string, from, to time.Time) (int, error) {
	var n int
	err := s.pool.QueryRow(ctx, `
		SELECT count(DISTINCT ia.incident_id)
		FROM incident_alerts ia
		JOIN alert_transitions t ON t.alert_instance_id = ia.alert_instance_id
		WHERE t.tenant_id=$1 AND t.to_state='firing'
		  AND t.transition_at >= $2 AND t.transition_at < $3`, tenantID, from, to).Scan(&n)
	return n, err
}

// CountNotifications returns the notification tasks created in the window
// (alert + escalation subjects) and how many were silenced.
func (s *QueryStore) CountNotifications(ctx context.Context, tenantID string, from, to time.Time) (int, int, error) {
	var total, suppressed int
	err := s.pool.QueryRow(ctx, `
		SELECT count(*), count(*) FILTER (WHERE status='suppressed')
		FROM notification_outbox
		WHERE tenant_id=$1 AND created_at >= $2 AND created_at < $3`, tenantID, from, to).Scan(&total, &suppressed)
	return total, suppressed, err
}

// DayInputs computes the raw aggregates for one tenant-day (P12-008).
func (s *QueryStore) DayInputs(ctx context.Context, tenantID string, day time.Time) (quality.DayInputs, error) {
	var in quality.DayInputs
	from, to := day, day.Add(24*time.Hour)
	if err := s.pool.QueryRow(ctx, `
		SELECT count(*), count(DISTINCT i.fingerprint)
		FROM alert_transitions t
		JOIN alert_instances i ON i.id = t.alert_instance_id
		WHERE t.tenant_id=$1 AND t.to_state='firing'
		  AND t.transition_at >= $2 AND t.transition_at < $3`,
		tenantID, from, to).Scan(&in.FiringTransitions, &in.DistinctFingerprints); err != nil {
		return in, err
	}
	if err := s.pool.QueryRow(ctx, `
		SELECT count(*), count(*) FILTER (WHERE status='suppressed')
		FROM notification_outbox
		WHERE tenant_id=$1 AND created_at >= $2 AND created_at < $3`,
		tenantID, from, to).Scan(&in.NotificationsTotal, &in.NotificationsSuppressed); err != nil {
		return in, err
	}
	if err := s.pool.QueryRow(ctx, `
		SELECT count(*), count(*) FILTER (WHERE EXISTS (
			SELECT 1 FROM audit_logs a
			WHERE a.tenant_id = i.tenant_id AND a.operation='incident.ack' AND a.object_id = i.id::text))
		FROM incidents i
		WHERE i.tenant_id=$1 AND i.created_at >= $2 AND i.created_at < $3`,
		tenantID, from, to).Scan(&in.IncidentsCreated, &in.IncidentsCreatedAcked); err != nil {
		return in, err
	}
	// MTTA cohort: incidents whose FIRST ack landed inside the day.
	if err := s.pool.QueryRow(ctx, `
		WITH ack AS (
			SELECT object_id AS incident_id, min(created_at) AS ack_at
			FROM audit_logs
			WHERE tenant_id=$1 AND operation='incident.ack' AND created_at >= $2 AND created_at < $3
			GROUP BY object_id
		)
		SELECT count(*), COALESCE(sum(EXTRACT(EPOCH FROM (ack.ack_at - i.created_at)))::bigint, 0)
		FROM ack
		JOIN incidents i ON i.id::text = ack.incident_id AND i.tenant_id=$1`,
		tenantID, from, to).Scan(&in.IncidentsAcked, &in.AckSecondsSum); err != nil {
		return in, err
	}
	// MTTR cohort: incidents closed inside the day (closed_at is the precise
	// close instant; updated_at also moves on other version bumps).
	if err := s.pool.QueryRow(ctx, `
		SELECT count(*),
		       count(*) FILTER (WHERE NOT EXISTS (
		         SELECT 1 FROM audit_logs a
		         WHERE a.tenant_id = i.tenant_id AND a.operation='incident.ack' AND a.object_id = i.id::text)),
		       COALESCE(sum(EXTRACT(EPOCH FROM (i.closed_at - i.created_at)))::bigint, 0)
		FROM incidents i
		WHERE i.tenant_id=$1 AND i.status='closed'
		  AND i.closed_at >= $2 AND i.closed_at < $3`,
		tenantID, from, to).Scan(&in.IncidentsClosed, &in.IncidentsClosedUnacked, &in.CloseSecondsSum); err != nil {
		return in, err
	}
	return in, nil
}

// UpsertDaily persists one computed rollup row (idempotent).
func (s *QueryStore) UpsertDaily(ctx context.Context, row quality.DailyRow) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO quality_daily
			(tenant_id, day, rule_version, firing_transitions, distinct_fingerprints, repeat_rate,
			 incidents_created, incidents_acked, unacked_rate, mtta_seconds,
			 incidents_closed, mttr_seconds, notifications_total, notifications_suppressed,
			 suppress_rate, false_positive_rate, computed_at)
		VALUES ($1,$2::date,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,now())
		ON CONFLICT (tenant_id, day) DO UPDATE SET
			rule_version=EXCLUDED.rule_version,
			firing_transitions=EXCLUDED.firing_transitions,
			distinct_fingerprints=EXCLUDED.distinct_fingerprints,
			repeat_rate=EXCLUDED.repeat_rate,
			incidents_created=EXCLUDED.incidents_created,
			incidents_acked=EXCLUDED.incidents_acked,
			unacked_rate=EXCLUDED.unacked_rate,
			mtta_seconds=EXCLUDED.mtta_seconds,
			incidents_closed=EXCLUDED.incidents_closed,
			mttr_seconds=EXCLUDED.mttr_seconds,
			notifications_total=EXCLUDED.notifications_total,
			notifications_suppressed=EXCLUDED.notifications_suppressed,
			suppress_rate=EXCLUDED.suppress_rate,
			false_positive_rate=EXCLUDED.false_positive_rate,
			computed_at=now()`,
		row.TenantID, row.Day, row.RuleVersion, row.FiringTransitions, row.DistinctFingerprints, row.RepeatRate,
		row.IncidentsCreated, row.IncidentsAcked, row.UnackedRate, row.MTTASeconds,
		row.IncidentsClosed, row.MTTRSeconds, row.NotificationsTotal, row.NotificationsSuppressed,
		row.SuppressRate, row.FalsePositiveRate)
	return err
}

// ListDaily returns persisted rollups for [from, to] (date granular), newest
// first.
func (s *QueryStore) ListDaily(ctx context.Context, tenantID string, from, to time.Time) ([]quality.DailyRow, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT tenant_id::text, day::text, rule_version,
		       firing_transitions, distinct_fingerprints, repeat_rate,
		       incidents_created, incidents_acked, unacked_rate, mtta_seconds,
		       incidents_closed, mttr_seconds, notifications_total, notifications_suppressed,
		       suppress_rate, false_positive_rate, computed_at
		FROM quality_daily
		WHERE tenant_id=$1 AND day >= $2::date AND day <= $3::date
		ORDER BY day DESC`, tenantID, from.Format("2006-01-02"), to.Format("2006-01-02"))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []quality.DailyRow
	for rows.Next() {
		var row quality.DailyRow
		if err := rows.Scan(&row.TenantID, &row.Day, &row.RuleVersion,
			&row.FiringTransitions, &row.DistinctFingerprints, &row.RepeatRate,
			&row.IncidentsCreated, &row.IncidentsAcked, &row.UnackedRate, &row.MTTASeconds,
			&row.IncidentsClosed, &row.MTTRSeconds, &row.NotificationsTotal, &row.NotificationsSuppressed,
			&row.SuppressRate, &row.FalsePositiveRate, &row.ComputedAt); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// TenantsWithFiring lists tenants with firing transitions since `since`
// (scheduler input for the daily rollup).
func (s *QueryStore) TenantsWithFiring(ctx context.Context, since time.Time) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT tenant_id::text FROM alert_transitions
		WHERE to_state='firing' AND transition_at >= $1`, since)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var t string
		if err := rows.Scan(&t); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

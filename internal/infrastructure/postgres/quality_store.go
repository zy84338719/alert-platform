package postgres

import (
	"context"
	"time"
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

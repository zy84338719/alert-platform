package postgres

import (
	"context"
	"time"

	"github.com/example/alert-platform/internal/application/incident"
)

// CloseResolvedIncidents implements incident.AutocloseStore (P13 治理).
//
// An incident is closed when every linked alert is resolved AND the most recent
// state change among them is older than grace. The EXISTS guard keeps incidents
// without links untouched (an anomaly worth seeing, not silently closing).
// close_reason='auto_resolved' stays distinguishable from 'auto_merged'.
func (s *IncidentStore) CloseResolvedIncidents(ctx context.Context, grace time.Duration) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE incidents i
		SET status='closed', close_reason='auto_resolved', closed_at=now(),
		    version=i.version+1, updated_at=now()
		WHERE i.status IN ('open','acknowledged','mitigated')
		  AND EXISTS (SELECT 1 FROM incident_alerts ia WHERE ia.incident_id=i.id)
		  AND NOT EXISTS (SELECT 1 FROM incident_alerts ia
		                  JOIN alert_instances a ON a.id = ia.alert_instance_id
		                  WHERE ia.incident_id = i.id AND a.monitor_state <> 'resolved')
		  AND COALESCE((SELECT max(a.last_transition_at) FROM incident_alerts ia
		                JOIN alert_instances a ON a.id = ia.alert_instance_id
		                WHERE ia.incident_id = i.id), i.updated_at)
		      < now() - $1::interval`, secondsOf(grace))
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

var _ incident.AutocloseStore = (*IncidentStore)(nil)

package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/example/alert-platform/internal/application/correlation"
	"github.com/example/alert-platform/internal/application/incident"
)

// IncidentStore implements incident.Store.
type IncidentStore struct{ pool *pgxpool.Pool }

// NewIncidentStore builds the incident store.
func NewIncidentStore(pool *pgxpool.Pool) *IncidentStore { return &IncidentStore{pool: pool} }

const incidentCols = `i.id::text, i.tenant_id::text, i.correlation_key, i.title, i.status, i.priority,
	COALESCE(i.owner_team_id,''), i.version, i.created_at, i.updated_at,
	COALESCE((SELECT a.alert_instance_id::text FROM incident_alerts a WHERE a.incident_id=i.id LIMIT 1),'')`

func scanIncident(row pgx.Row) (*incident.Incident, error) {
	var in incident.Incident
	if err := row.Scan(&in.IncidentID, &in.TenantID, &in.CorrelationKey, &in.Title, &in.Status,
		&in.Priority, &in.OwnerTeamID, &in.Version, &in.CreatedAt, &in.UpdatedAt, &in.AlertInstanceID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, incident.ErrNotFound
		}
		return nil, err
	}
	return &in, nil
}

// Get returns one incident, tenant-scoped.
func (s *IncidentStore) Get(ctx context.Context, tenantID, incidentID string) (*incident.Incident, error) {
	return scanIncident(s.pool.QueryRow(ctx, `
		SELECT `+incidentCols+` FROM incidents i WHERE i.tenant_id=$1 AND i.id=$2`,
		tenantID, incidentID))
}

// List filters by status, newest first, offset-paged.
func (s *IncidentStore) List(ctx context.Context, tenantID, status string, pageSize int, pageToken string) ([]incident.Incident, string, error) {
	where := "i.tenant_id=$1"
	args := []any{tenantID}
	if status != "" {
		args = append(args, status)
		where += " AND i.status=$" + strconv.Itoa(len(args))
	}
	offset := offsetToken(pageToken)
	args = append(args, pageSize, offset)
	rows, err := s.pool.Query(ctx, `
		SELECT `+incidentCols+` FROM incidents i WHERE `+where+`
		ORDER BY i.created_at DESC`+pageLimitClause(len(args)), args...)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	var out []incident.Incident
	for rows.Next() {
		in, err := scanIncident(rows)
		if err != nil {
			return nil, "", err
		}
		out = append(out, *in)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	next := ""
	if offset+len(out) >= pageSize {
		next = strconv.Itoa(offset + len(out))
	}
	return out, next, nil
}

// Acknowledge: optimistic version check + idempotency by audit marker.
// The idempotency key is recorded as an audit row; a replayed key returns the
// current incident without a second transition (audit is the dedup ledger).
func (s *IncidentStore) Acknowledge(ctx context.Context, tenantID, incidentID, actor, idempotencyKey string, expectedVersion int64) (*incident.Incident, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Idempotent replay: same actor+key already acked -> return current.
	var marker string
	err = tx.QueryRow(ctx, `
		SELECT object_id FROM audit_logs
		WHERE tenant_id=$1 AND actor_id=$2 AND operation='incident.ack'
		  AND details->>'idempotency_key'=$3 LIMIT 1`,
		tenantID, actor, idempotencyKey).Scan(&marker)
	switch {
	case err == nil:
		if err := tx.Commit(ctx); err != nil {
			return nil, err
		}
		return s.Get(ctx, tenantID, incidentID)
	case errors.Is(err, pgx.ErrNoRows):
		// first ack
	default:
		return nil, err
	}

	var currentStatus string
	var version int64
	if err := tx.QueryRow(ctx, `
		SELECT status, version FROM incidents
		WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, tenantID, incidentID).
		Scan(&currentStatus, &version); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, incident.ErrNotFound
		}
		return nil, err
	}
	if version != expectedVersion {
		return nil, incident.ErrVersionConflict
	}
	switch currentStatus {
	case incident.StatusOpen:
		// open -> acknowledged (the only automated hop; later hops are P5)
	case incident.StatusAcknowledged:
		// same-key replay handled above; a DIFFERENT key acking an already
		// acknowledged incident is a no-op success (human re-confirm).
	default:
		return nil, incident.ErrInvalidStatus
	}
	tag, err := tx.Exec(ctx, `
		UPDATE incidents SET status=$3, version=version+1, updated_at=now()
		WHERE tenant_id=$1 AND id=$2 AND version=$4`,
		tenantID, incidentID, incident.StatusAcknowledged, expectedVersion)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() == 0 {
		return nil, incident.ErrVersionConflict
	}
	if err := writeAuditTx(ctx, tx, tenantID, actor, "incident.ack", "incident", incidentID,
		map[string]any{"idempotency_key": idempotencyKey}); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return s.Get(ctx, tenantID, incidentID)
}

// LinkAlert adds a manual correlation row, bumps the incident version, writes
// the audit entry and a manual correlation_decisions row (P12-003: who linked
// it and why). Idempotent per (incident, instance): a repeat just returns the
// current version.
func (s *IncidentStore) LinkAlert(ctx context.Context, tenantID, incidentID, instanceID, actor, reason string, expectedVersion int64) (int64, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var version int64
	if err := tx.QueryRow(ctx, `
		SELECT version FROM incidents WHERE tenant_id=$1 AND id=$2 FOR UPDATE`,
		tenantID, incidentID).Scan(&version); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, incident.ErrNotFound
		}
		return 0, err
	}
	if version != expectedVersion {
		return 0, incident.ErrVersionConflict
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO incident_alerts (tenant_id, incident_id, alert_instance_id, relation_type)
		VALUES ($1,$2,$3,'manual')
		ON CONFLICT (incident_id, alert_instance_id) DO NOTHING`,
		tenantID, incidentID, instanceID)
	if err != nil {
		return 0, err
	}
	if tag.RowsAffected() > 0 {
		if _, err := tx.Exec(ctx, `
			UPDATE incidents SET version=version+1, updated_at=now()
			WHERE tenant_id=$1 AND id=$2`, tenantID, incidentID); err != nil {
			return 0, err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO correlation_decisions
				(id, tenant_id, incident_id, alert_instance_id, relation_type, rule_version, reason, decided_by)
			VALUES ($1,$2,$3,$4,'manual','manual/v1',$5,$6)
			ON CONFLICT (incident_id, alert_instance_id) WHERE decision='merged' DO NOTHING`,
			uuid.NewString(), tenantID, incidentID, instanceID, reason, actor); err != nil {
			return 0, err
		}
		if err := writeAuditTx(ctx, tx, tenantID, actor, "incident.link_alert", "incident", incidentID,
			map[string]any{"instance_id": instanceID, "reason": reason}); err != nil {
			return 0, err
		}
		version++
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return version, nil
}

// UnlinkAlert removes a manual OR auto_correlated link and records the
// reversal (actor + reason) in the audit trail and the decision ledger
// (INC-001/006, P12-003). An auto link is SPLIT: the alert's original solo
// incident is reopened (when it was auto-closed) and the derived 1:1 link is
// restored — the alert returns to where it came from. derived_1to1 rows are
// the alert's own self link and can never be unlinked.
func (s *IncidentStore) UnlinkAlert(ctx context.Context, tenantID, incidentID, instanceID, actor, reason string) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var relation string
	err = tx.QueryRow(ctx, `
		SELECT relation_type FROM incident_alerts
		WHERE tenant_id=$1 AND incident_id=$2 AND alert_instance_id=$3 FOR UPDATE`,
		tenantID, incidentID, instanceID).Scan(&relation)
	if errors.Is(err, pgx.ErrNoRows) {
		return incident.ErrNotFound
	}
	if err != nil {
		return err
	}
	if relation == "derived_1to1" {
		return incident.ErrNotFound // the alert's own self link is not removable
	}
	if _, err := tx.Exec(ctx, `
		DELETE FROM incident_alerts
		WHERE tenant_id=$1 AND incident_id=$2 AND alert_instance_id=$3`,
		tenantID, incidentID, instanceID); err != nil {
		return err
	}
	restored := ""
	if relation == "auto_correlated" {
		var original *string
		err := tx.QueryRow(ctx, `
			SELECT original_incident_id::text FROM correlation_decisions
			WHERE tenant_id=$1 AND incident_id=$2 AND alert_instance_id=$3 AND decision='merged'`,
			tenantID, incidentID, instanceID).Scan(&original)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if original != nil && *original != "" {
			// Reopen only incidents the merge itself retired; a human-closed
			// incident keeps its state (the link is still restored).
			if _, err := tx.Exec(ctx, `
				UPDATE incidents SET status='open', close_reason='', version=version+1, updated_at=now()
				WHERE tenant_id=$1 AND id=$2 AND status='closed' AND close_reason='auto_merged'`,
				tenantID, *original); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO incident_alerts (tenant_id, incident_id, alert_instance_id, relation_type)
				VALUES ($1,$2,$3,'derived_1to1')
				ON CONFLICT (incident_id, alert_instance_id) DO NOTHING`,
				tenantID, *original, instanceID); err != nil {
				return err
			}
			restored = *original
		}
	}
	if _, err := tx.Exec(ctx, `
		UPDATE correlation_decisions
		SET decision='unlinked', resolved_by=$4, resolved_at=now(), resolve_reason=$5
		WHERE tenant_id=$1 AND incident_id=$2 AND alert_instance_id=$3 AND decision='merged'`,
		tenantID, incidentID, instanceID, actor, reason); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE incidents SET version=version+1, updated_at=now()
		WHERE tenant_id=$1 AND id=$2`, tenantID, incidentID); err != nil {
		return err
	}
	if err := writeAuditTx(ctx, tx, tenantID, actor, "incident.unlink_alert", "incident", incidentID,
		map[string]any{"instance_id": instanceID, "reason": reason, "relation_type": relation, "restored_incident": restored}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// IncidentDetail is the workbench payload (INC-003/008): the incident, its
// linked alerts with evidence, and the escalation trail.
type IncidentDetail struct {
	Incident     incident.Incident
	LinkedAlerts []LinkedAlert
	Escalations  []Escalation
}

// LinkedAlert carries the correlation provenance of one link.
type LinkedAlert struct {
	InstanceID   string
	RelationType string // derived_1to1 | manual | auto_correlated
	Name         string
	Severity     string
	State        string
	StartedAt    time.Time
	// P12-003 decision provenance: set for auto_correlated/manual links, empty
	// for the derived_1to1 self link.
	Evidence    []string
	RuleVersion string
	DecidedBy   string
	DecidedAt   *time.Time
	Reason      string
}

// Escalation is one recorded stage bump (INC-005).
type Escalation struct {
	Stage         int
	PolicyVersion int64
	NotifiedAt    time.Time
}

// GetDetail loads the workbench view (INC-003).
func (s *IncidentStore) GetDetail(ctx context.Context, tenantID, incidentID string) (*IncidentDetail, error) {
	in, err := s.Get(ctx, tenantID, incidentID)
	if err != nil {
		return nil, err
	}
	d := &IncidentDetail{Incident: *in}
	rows, err := s.pool.Query(ctx, `
		SELECT ia.alert_instance_id::text, ia.relation_type, i.name, i.severity, i.monitor_state, i.starts_at,
		       d.rule_version, d.decided_by, d.decided_at, d.evidence::text, d.reason
		FROM incident_alerts ia
		JOIN alert_instances i ON i.id = ia.alert_instance_id AND i.tenant_id = ia.tenant_id
		LEFT JOIN correlation_decisions d
		  ON d.tenant_id = ia.tenant_id AND d.incident_id = ia.incident_id
		 AND d.alert_instance_id = ia.alert_instance_id AND d.decision='merged'
		WHERE ia.tenant_id=$1 AND ia.incident_id=$2
		ORDER BY i.starts_at`, tenantID, incidentID)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var la LinkedAlert
		var ruleVersion, decidedBy, reason, evidenceRaw *string
		var decidedAt *time.Time
		if err := rows.Scan(&la.InstanceID, &la.RelationType, &la.Name, &la.Severity, &la.State, &la.StartedAt,
			&ruleVersion, &decidedBy, &decidedAt, &evidenceRaw, &reason); err != nil {
			rows.Close()
			return nil, err
		}
		if ruleVersion != nil {
			la.RuleVersion = *ruleVersion
		}
		if decidedBy != nil {
			la.DecidedBy = *decidedBy
		}
		if decidedAt != nil {
			la.DecidedAt = decidedAt
		}
		if reason != nil {
			la.Reason = *reason
		}
		if evidenceRaw != nil && *evidenceRaw != "" {
			var evs []correlation.Evidence
			if err := json.Unmarshal([]byte(*evidenceRaw), &evs); err == nil {
				for _, e := range evs {
					la.Evidence = append(la.Evidence, e.Kind+":"+e.Value)
				}
			}
		}
		d.LinkedAlerts = append(d.LinkedAlerts, la)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	erows, err := s.pool.Query(ctx, `
		SELECT stage, policy_version, notified_at FROM incident_escalations
		WHERE tenant_id=$1 AND incident_id=$2 ORDER BY notified_at`, tenantID, incidentID)
	if err != nil {
		return nil, err
	}
	for erows.Next() {
		var e Escalation
		if err := erows.Scan(&e.Stage, &e.PolicyVersion, &e.NotifiedAt); err != nil {
			erows.Close()
			return nil, err
		}
		d.Escalations = append(d.Escalations, e)
	}
	erows.Close()
	return d, erows.Err()
}

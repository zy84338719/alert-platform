package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/example/alert-platform/internal/application/policymgmt"
)

// PolicyStore implements policymgmt.Store (routes + silences + channels).
// Every mutation appends a policy_revisions row in the SAME transaction
// (P12-004): full post-change snapshot (channel secrets redacted) + a
// field-level diff + the actor, so any policy can be inspected version by
// version and replayed.
type PolicyStore struct{ pool *pgxpool.Pool }

// NewPolicyStore builds the management store.
func NewPolicyStore(pool *pgxpool.Pool) *PolicyStore { return &PolicyStore{pool: pool} }

// revisionTime renders timestamps deterministically for snapshots/diffs.
func revisionTime(t time.Time) string { return t.UTC().Format(time.RFC3339) }

// nextRevisionVersion returns the next per-object revision sequence value
// inside the caller's transaction.
func nextRevisionVersion(ctx context.Context, tx pgx.Tx, tenantID, objectType, objectID string) (int64, error) {
	var v int64
	err := tx.QueryRow(ctx, `
		SELECT COALESCE(max(version),0)+1 FROM policy_revisions
		WHERE tenant_id=$1 AND object_type=$2 AND object_id=$3`,
		tenantID, objectType, objectID).Scan(&v)
	return v, err
}

// writePolicyRevision appends one revision row: the state AFTER the change plus
// a field-level diff (from→to). Callers run inside the mutation transaction.
func writePolicyRevision(ctx context.Context, tx pgx.Tx, tenantID, objectType, objectID, actor, action string, snapshot, diff map[string]any) error {
	version, err := nextRevisionVersion(ctx, tx, tenantID, objectType, objectID)
	if err != nil {
		return err
	}
	rawSnapshot, _ := json.Marshal(snapshot)
	rawDiff, _ := json.Marshal(diff)
	_, err = tx.Exec(ctx, `
		INSERT INTO policy_revisions
			(id, tenant_id, object_type, object_id, version, action, snapshot, diff, actor)
		VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb,$8::jsonb,$9)`,
		uuid.NewString(), tenantID, objectType, objectID, version, action, rawSnapshot, rawDiff, actor)
	return err
}

// CreateRoute appends a new immutable route version (policy_versions) and its
// revision row.
func (s *PolicyStore) CreateRoute(ctx context.Context, actor string, r *policymgmt.Route) error {
	r.PolicyID = uuid.NewString()
	spec, err := json.Marshal(map[string]any{
		"priority":  r.Priority,
		"matchers":  r.Matchers,
		"receivers": r.Receivers,
	})
	if err != nil {
		return err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	// Version = max(existing)+1 within (tenant, policy_type='route').
	var maxVer int64
	if err := tx.QueryRow(ctx, `
		SELECT COALESCE(max(version), 0) FROM policy_versions
		WHERE tenant_id=$1 AND policy_type='route'`, r.TenantID).Scan(&maxVer); err != nil {
		return err
	}
	r.Version = maxVer + 1
	if _, err := tx.Exec(ctx, `
		INSERT INTO policy_versions (id, tenant_id, version, policy_type, spec)
		VALUES ($1,$2,$3,'route',$4)`, r.PolicyID, r.TenantID, r.Version, spec); err != nil {
		return err
	}
	if err := writePolicyRevision(ctx, tx, r.TenantID, "route", r.PolicyID, actor, "create",
		map[string]any{
			"policy_id": r.PolicyID, "policy_version": r.Version,
			"priority": r.Priority, "matchers": r.Matchers, "receivers": r.Receivers,
			"enabled": true,
		}, nil); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// ListRoutes returns the tenant's enabled routes priority-ordered.
func (s *PolicyStore) ListRoutes(ctx context.Context, tenantID string) ([]*policymgmt.Route, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id::text, version, spec FROM policy_versions
		WHERE tenant_id=$1 AND policy_type='route' AND enabled
		ORDER BY (spec->>'priority')::int ASC`, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*policymgmt.Route
	for rows.Next() {
		var r policymgmt.Route
		var spec []byte
		if err := rows.Scan(&r.PolicyID, &r.Version, &spec); err != nil {
			return nil, err
		}
		var parsed struct {
			Priority  int64                      `json:"priority"`
			Matchers  []policymgmt.Matcher       `json:"matchers"`
			Receivers []policymgmt.RouteReceiver `json:"receivers"`
		}
		if err := json.Unmarshal(spec, &parsed); err != nil {
			return nil, err
		}
		r.TenantID, r.Priority, r.Matchers, r.Receivers = tenantID, parsed.Priority, parsed.Matchers, parsed.Receivers
		out = append(out, &r)
	}
	return out, rows.Err()
}

// SetRouteEnabled flips a route version (optimistic check on expected) and
// records the enable/disable revision. A no-op toggle writes no revision.
func (s *PolicyStore) SetRouteEnabled(ctx context.Context, tenantID, policyID string, enabled bool, expectedVersion int64, actor string) (int64, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var curEnabled bool
	var curVersion int64
	err = tx.QueryRow(ctx, `
		SELECT enabled, version FROM policy_versions
		WHERE tenant_id=$1 AND id=$2 AND policy_type='route' FOR UPDATE`,
		tenantID, policyID).Scan(&curEnabled, &curVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, policymgmt.ErrVersionConflict
	}
	if err != nil {
		return 0, err
	}
	if curVersion != expectedVersion {
		return 0, policymgmt.ErrVersionConflict
	}
	if curEnabled == enabled {
		return expectedVersion, tx.Commit(ctx)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE policy_versions SET enabled=$4
		WHERE tenant_id=$1 AND id=$2 AND policy_type='route' AND version=$3`,
		tenantID, policyID, expectedVersion, enabled); err != nil {
		return 0, err
	}
	action := "disable"
	if enabled {
		action = "enable"
	}
	if err := writePolicyRevision(ctx, tx, tenantID, "route", policyID, actor, action,
		map[string]any{"policy_id": policyID, "policy_version": curVersion, "enabled": enabled},
		map[string]any{"enabled": map[string]any{"from": curEnabled, "to": enabled}}); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return expectedVersion, nil
}

// --- silences ---

// CreateSilence inserts the window and its create revision.
func (s *PolicyStore) CreateSilence(ctx context.Context, tenantID, actor string, sl *policymgmt.Silence) error {
	sl.SilenceID = uuid.NewString()
	matchers, err := json.Marshal(sl.Matchers)
	if err != nil {
		return err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `
		INSERT INTO silences (id, tenant_id, matchers, starts_at, ends_at, created_by, reason)
		VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		sl.SilenceID, sl.TenantID, matchers, sl.StartsAt, sl.EndsAt, sl.CreatedBy, sl.Reason); err != nil {
		return err
	}
	if err := writePolicyRevision(ctx, tx, tenantID, "silence", sl.SilenceID, actor, "create",
		map[string]any{
			"silence_id": sl.SilenceID, "matchers": sl.Matchers,
			"starts_at": revisionTime(sl.StartsAt), "ends_at": revisionTime(sl.EndsAt),
			"created_by": sl.CreatedBy, "reason": sl.Reason, "version": sl.Version,
		}, nil); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *PolicyStore) ListSilences(ctx context.Context, tenantID string, includeExpired bool) ([]*policymgmt.Silence, error) {
	q := `SELECT id::text, matchers, starts_at, ends_at, created_by, reason, version
		FROM silences WHERE tenant_id=$1`
	if !includeExpired {
		q += ` AND ends_at > now()`
	}
	q += ` ORDER BY created_at DESC`
	rows, err := s.pool.Query(ctx, q, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*policymgmt.Silence
	for rows.Next() {
		var sl policymgmt.Silence
		var matchers []byte
		if err := rows.Scan(&sl.SilenceID, &matchers, &sl.StartsAt, &sl.EndsAt, &sl.CreatedBy, &sl.Reason, &sl.Version); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(matchers, &sl.Matchers); err != nil {
			return nil, err
		}
		sl.TenantID = tenantID
		out = append(out, &sl)
	}
	return out, rows.Err()
}

// RevokeSilence closes the window (ends_at = now) — revocation, not deletion —
// and records the revoke revision with the old/new window.
func (s *PolicyStore) RevokeSilence(ctx context.Context, tenantID, silenceID, actor string) (*policymgmt.Silence, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var oldEnds time.Time
	err = tx.QueryRow(ctx, `
		SELECT ends_at FROM silences WHERE tenant_id=$1 AND id=$2 FOR UPDATE`,
		tenantID, silenceID).Scan(&oldEnds)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, policymgmt.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if !oldEnds.After(time.Now()) {
		return nil, policymgmt.ErrNotFound // already expired: nothing to revoke
	}
	tag, err := tx.Exec(ctx, `
		UPDATE silences SET ends_at=now(), version=version+1, updated_at=now()
		WHERE tenant_id=$1 AND id=$2 AND ends_at > now()`, tenantID, silenceID)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() == 0 {
		return nil, policymgmt.ErrNotFound
	}
	row := tx.QueryRow(ctx, `
		SELECT id::text, matchers, starts_at, ends_at, created_by, reason, version
		FROM silences WHERE tenant_id=$1 AND id=$2`, tenantID, silenceID)
	sl, err := scanSilence(row, tenantID)
	if err != nil {
		return nil, err
	}
	if err := writePolicyRevision(ctx, tx, tenantID, "silence", silenceID, actor, "revoke",
		map[string]any{
			"silence_id": sl.SilenceID, "matchers": sl.Matchers,
			"starts_at": revisionTime(sl.StartsAt), "ends_at": revisionTime(sl.EndsAt),
			"created_by": sl.CreatedBy, "reason": sl.Reason, "version": sl.Version,
		},
		map[string]any{"ends_at": map[string]any{"from": revisionTime(oldEnds), "to": revisionTime(sl.EndsAt)}}); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return sl, nil
}

func scanSilence(row pgx.Row, tenantID string) (*policymgmt.Silence, error) {
	var sl policymgmt.Silence
	var matchers []byte
	if err := row.Scan(&sl.SilenceID, &matchers, &sl.StartsAt, &sl.EndsAt, &sl.CreatedBy, &sl.Reason, &sl.Version); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, policymgmt.ErrNotFound
		}
		return nil, err
	}
	if err := json.Unmarshal(matchers, &sl.Matchers); err != nil {
		return nil, err
	}
	sl.TenantID = tenantID
	return &sl, nil
}

// --- channels ---

// CreateChannel inserts the channel (demoting the previous default atomically)
// and its create revision. The revision snapshot redacts the secret — the
// ledger must never duplicate credential material.
func (s *PolicyStore) CreateChannel(ctx context.Context, tenantID, actor string, ch *policymgmt.Channel) error {
	ch.TenantID = tenantID
	ch.ChannelID = uuid.NewString()
	cfg := map[string]any{"webhook_url": ch.WebhookURL}
	if ch.Secret != "" {
		cfg["secret"] = ch.Secret
	}
	raw, _ := json.Marshal(cfg)
	snapshot := map[string]any{
		"channel_id": ch.ChannelID, "name": ch.Name, "type": ch.Type,
		"webhook_url": ch.WebhookURL, "enabled": true, "is_default": ch.IsDefault,
	}
	if ch.Secret != "" {
		snapshot["secret"] = "[set]"
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if ch.IsDefault {
		// one default per tenant: demote the previous one atomically.
		if _, err := tx.Exec(ctx, `UPDATE notification_channels SET is_default=false WHERE tenant_id=$1 AND is_default`, ch.TenantID); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO notification_channels (id, tenant_id, name, type, config, is_default)
		VALUES ($1,$2,$3,$4,$5,$6)`,
		ch.ChannelID, ch.TenantID, ch.Name, ch.Type, raw, ch.IsDefault); err != nil {
		return err
	}
	if err := writePolicyRevision(ctx, tx, ch.TenantID, "channel", ch.ChannelID, actor, "create", snapshot, nil); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *PolicyStore) ListChannels(ctx context.Context, tenantID string) ([]*policymgmt.Channel, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id::text, name, type, config->>'webhook_url', enabled, is_default
		FROM notification_channels WHERE tenant_id=$1 ORDER BY created_at`, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*policymgmt.Channel
	for rows.Next() {
		var ch policymgmt.Channel
		if err := rows.Scan(&ch.ChannelID, &ch.Name, &ch.Type, &ch.WebhookURL, &ch.Enabled, &ch.IsDefault); err != nil {
			return nil, err
		}
		ch.TenantID = tenantID
		out = append(out, &ch)
	}
	return out, rows.Err()
}

// SetChannelEnabled flips the channel and records the enable/disable revision.
func (s *PolicyStore) SetChannelEnabled(ctx context.Context, tenantID, channelID string, enabled bool, actor string) (*policymgmt.Channel, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var curEnabled bool
	err = tx.QueryRow(ctx, `
		SELECT enabled FROM notification_channels WHERE tenant_id=$1 AND id=$2 FOR UPDATE`,
		tenantID, channelID).Scan(&curEnabled)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, policymgmt.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if curEnabled != enabled {
		if _, err := tx.Exec(ctx, `
			UPDATE notification_channels SET enabled=$3, updated_at=now()
			WHERE tenant_id=$1 AND id=$2`, tenantID, channelID, enabled); err != nil {
			return nil, err
		}
		action := "disable"
		if enabled {
			action = "enable"
		}
		if err := writePolicyRevision(ctx, tx, tenantID, "channel", channelID, actor, action,
			map[string]any{"channel_id": channelID, "enabled": enabled},
			map[string]any{"enabled": map[string]any{"from": curEnabled, "to": enabled}}); err != nil {
			return nil, err
		}
	}
	row := tx.QueryRow(ctx, `
		SELECT id::text, name, type, config->>'webhook_url', enabled, is_default
		FROM notification_channels WHERE tenant_id=$1 AND id=$2`, tenantID, channelID)
	var ch policymgmt.Channel
	if err := row.Scan(&ch.ChannelID, &ch.Name, &ch.Type, &ch.WebhookURL, &ch.Enabled, &ch.IsDefault); err != nil {
		return nil, err
	}
	ch.TenantID = tenantID
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &ch, nil
}

// PolicyRevisions lists one object's revision history newest-first (P12-004).
// The JSON-shaped rows feed the handwritten ops endpoint directly.
func (s *PolicyStore) PolicyRevisions(ctx context.Context, tenantID, objectType, objectID string, limit int) ([]map[string]any, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id::text, version, action, actor, created_at, snapshot::text, diff::text
		FROM policy_revisions
		WHERE tenant_id=$1 AND object_type=$2 AND object_id=$3
		ORDER BY version DESC LIMIT $4`, tenantID, objectType, objectID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]map[string]any, 0, limit)
	for rows.Next() {
		var id, action, actor, snapshot, diff string
		var version int64
		var createdAt time.Time
		if err := rows.Scan(&id, &version, &action, &actor, &createdAt, &snapshot, &diff); err != nil {
			return nil, err
		}
		var snapAny, diffAny any
		_ = json.Unmarshal([]byte(snapshot), &snapAny)
		_ = json.Unmarshal([]byte(diff), &diffAny)
		out = append(out, map[string]any{
			"revision_id": id, "object_type": objectType, "object_id": objectID,
			"version": version, "action": action, "actor": actor,
			"created_at": createdAt.UTC().Format(time.RFC3339),
			"snapshot":   snapAny, "diff": diffAny,
		})
	}
	return out, rows.Err()
}

var _ = time.Now // keep time import for future window validation

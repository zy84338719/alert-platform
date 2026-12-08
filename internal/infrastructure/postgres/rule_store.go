package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/example/alert-platform/internal/application/rules"
)

// RuleStore implements rules.Store over alert_rules (migration 0023).
type RuleStore struct{ pool *pgxpool.Pool }

func NewRuleStore(pool *pgxpool.Pool) *RuleStore { return &RuleStore{pool: pool} }

const ruleCols = `id::text, tenant_id::text, name, metric, comparator, threshold, for_seconds,
	severity, namespace, cluster_id, source_id::text, enabled, created_at, updated_at, version`

func scanRule(row pgx.Row) (*rules.Rule, error) {
	var r rules.Rule
	err := row.Scan(&r.ID, &r.TenantID, &r.Name, &r.Metric, &r.Comparator, &r.Threshold, &r.ForSeconds,
		&r.Severity, &r.Namespace, &r.ClusterID, &r.SourceID, &r.Enabled, &r.CreatedAt, &r.UpdatedAt, &r.Version)
	if err != nil {
		return nil, err
	}
	return &r, nil
}

func (s *RuleStore) Create(ctx context.Context, r *rules.Rule) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO alert_rules (id, tenant_id, name, metric, comparator, threshold, for_seconds,
		                         severity, namespace, cluster_id, source_id, enabled, created_at, updated_at, version)
		VALUES ($1::uuid,$2::uuid,$3,$4,$5,$6,$7,$8,$9,$10,$11::uuid,$12,$13,$14,$15)`,
		r.ID, r.TenantID, r.Name, r.Metric, r.Comparator, r.Threshold, r.ForSeconds,
		r.Severity, r.Namespace, r.ClusterID, r.SourceID, r.Enabled, r.CreatedAt, r.UpdatedAt, r.Version)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return fmt.Errorf("rule name %q already exists", r.Name)
		}
		return err
	}
	return nil
}

func (s *RuleStore) List(ctx context.Context, tenantID string) ([]*rules.Rule, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT `+ruleCols+` FROM alert_rules WHERE tenant_id=$1::uuid ORDER BY created_at DESC`, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []*rules.Rule{}
	for rows.Next() {
		r, err := scanRule(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// ListEnabled is deliberately cross-tenant: the engine evaluates every rule of
// the installation (each verdict carries its own tenant).
func (s *RuleStore) ListEnabled(ctx context.Context) ([]*rules.Rule, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT `+ruleCols+` FROM alert_rules WHERE enabled ORDER BY created_at`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []*rules.Rule{}
	for rows.Next() {
		r, err := scanRule(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *RuleStore) SetEnabled(ctx context.Context, tenantID, id string, enabled bool) (*rules.Rule, error) {
	row := s.pool.QueryRow(ctx, `
		UPDATE alert_rules SET enabled=$3, updated_at=now(), version=version+1
		WHERE tenant_id=$1::uuid AND id=$2::uuid
		RETURNING `+ruleCols, tenantID, id, enabled)
	r, err := scanRule(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, rules.ErrNotFound
	}
	return r, err
}

func (s *RuleStore) Delete(ctx context.Context, tenantID, id string) error {
	tag, err := s.pool.Exec(ctx,
		`DELETE FROM alert_rules WHERE tenant_id=$1::uuid AND id=$2::uuid`, tenantID, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return rules.ErrNotFound
	}
	return nil
}

// compile-time assertions the wiring depends on.
var (
	_ rules.Store  = (*RuleStore)(nil)
	_ rules.Leaser = (*Store)(nil)
)

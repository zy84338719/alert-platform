package postgres

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/lib/pq" // raw multi-statement exec for the SQL-idempotency check

	"github.com/example/alert-platform/internal/infrastructure/testenv"
)

// migrationsDir is relative to this package (internal/infrastructure/postgres).
const migrationsDir = "../../../migrations"

// wantTables is the authoritative inventory from migrations/0001_initial.up.sql,
// covering every object class in docs/05 §1 (source registration, policy
// snapshots, current alerts, state transitions, incidents, notification tasks,
// delivery attempts, audit, plus receipts/silences/outboxes). If the DDL adds
// or removes a table, update docs/05 §1 and this list together — the test is
// the consistency check demanded by docs/13 BASE-005.
var wantTables = []string{
	"alert_sources",
	"alert_instances",
	"alert_transitions",
	"audit_logs",
	"domain_outbox",
	"event_receipts",
	"incident_alerts",
	"incidents",
	"notification_attempts",
	"notification_outbox",
	"policy_versions",
	"silences",
	"source_credentials",       // 0002 (ING-003)
	"notification_channels",    // 0003 (NOTI-002)
	"platform_tokens",          // 0003 (AUTH-001)
	"edge_status",              // 0005 (MC-002)
	"edge_leases",              // 0004 (HT-002)
	"uid_history",              // 0006 (INC-004)
	"event_history",            // 0007 (P0-05 事件历史)
	"incident_escalations",     // 0006 (INC-005)
	"notification_authority",   // 0009 (P8-P0-01 通知权持久化)
	"edge_uplink_credentials",  // 0010 (P8-P0-02 Edge 上行身份)
	"transition_archive_queue", // 0014 (P10 归档队列)
	"component_leases",         // 0014 (P10 单写者租约)
	"correlation_decisions",    // 0017 (P12-003 关联决策台账)
	"policy_revisions",         // 0018 (P12-004 策略修订台账)
	"quality_daily",            // 0019 (P12-008 质量日滚存)
	"policy_rollouts",          // 0020 (P12-007 策略灰度门)
	"network_relations",        // 0021 (P12-002 网络证据边)
	"alert_rules",              // 0023 (P13 规则配置：平台侧指标规则)
}

func absMigrations(t *testing.T) string {
	t.Helper()
	dir, err := filepath.Abs(migrationsDir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "0001_initial.up.sql")); err != nil {
		t.Fatalf("migration files not found in %s: %v", dir, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "0002_source_credentials.up.sql")); err != nil {
		t.Fatalf("migration files not found in %s: %v", dir, err)
	}
	for _, name := range []string{
		"0003_channels_tokens.up.sql",
		"0004_edge_leases.up.sql",
		"0005_edge_status.up.sql",
		"0006_identity_history.up.sql",
	} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatalf("migration files not found in %s: %v", dir, err)
		}
	}
	return dir
}

// TestMigrateUpTwiceNoError is the BASE-005 acceptance core: a clean database
// migrates without error, a second run is a no-op without error, the SQL file
// itself is idempotent (IF NOT EXISTS), and the created table set matches
// docs/05 §1.
func TestMigrateUpTwiceNoError(t *testing.T) {
	dsn := testenv.StartPostgres(t)
	dir := absMigrations(t)

	v1, err := Up(dsn, dir)
	if err != nil {
		t.Fatalf("first Up on clean database: %v", err)
	}
	if v1 != 23 {
		t.Fatalf("version after first Up = %d, want 23 (0001..0023: P13 alert rules)", v1)
	}

	v2, err := Up(dsn, dir)
	if err != nil {
		t.Fatalf("second Up must not error (idempotent no-op): %v", err)
	}
	if v2 != 23 {
		t.Fatalf("version after second Up = %d, want 23", v2)
	}

	// SQL-level idempotency: execute the whole file again, bypassing the
	// version table. Every statement is CREATE ... IF NOT EXISTS, so this
	// must succeed — proving the DDL itself (not only the runner) is re-runnable.
	raw, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatalf("open raw connection: %v", err)
	}
	defer func() { _ = raw.Close() }()
	stmt, err := os.ReadFile(filepath.Join(dir, "0001_initial.up.sql"))
	if err != nil {
		t.Fatal(err)
	}
	stmt2, err := os.ReadFile(filepath.Join(dir, "0002_source_credentials.up.sql"))
	if err != nil {
		t.Fatal(err)
	}
	stmt3, err := os.ReadFile(filepath.Join(dir, "0003_channels_tokens.up.sql"))
	if err != nil {
		t.Fatal(err)
	}
	stmts456 := []byte{}
	for _, name := range []string{
		"0004_edge_leases.up.sql", "0005_edge_status.up.sql", "0006_identity_history.up.sql",
		"0007_event_history.up.sql", "0008_notify_lease_fencing.up.sql", "0009_notify_authority.up.sql",
		"0010_edge_uplink_credentials.up.sql",
		"0011_alert_instance_active_unique.up.sql",
		"0012_archive_cursor.up.sql",
		"0013_outbox_created_mode.up.sql",
		"0014_archive_queue.up.sql",
		"0015_shadow_audit_unique.up.sql",
		"0016_escalation_stage_unique.up.sql",
		"0017_correlation_decisions.up.sql",
		"0018_policy_revisions.up.sql",
		"0019_quality_daily.up.sql",
		"0020_policy_rollouts.up.sql",
		"0021_network_relations.up.sql",
		"0022_correlation_lookup_indexes.up.sql",
		"0023_alert_rules.up.sql",
	} {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		stmts456 = append(stmts456, []byte("\n")...)
		stmts456 = append(stmts456, b...)
	}
	stmt = append(stmt, []byte("\n")...)
	stmt = append(stmt, stmt2...)
	stmt = append(stmt, []byte("\n")...)
	stmt = append(stmt, stmt3...)
	stmt = append(stmt, stmts456...)
	if _, err := raw.Exec(string(stmt)); err != nil {
		t.Fatalf("raw re-execution of all migration files must be idempotent: %v", err)
	}

	// Table inventory vs docs/05 §1 (see wantTables).
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool: %v", err)
	}
	defer pool.Close()
	rows, err := pool.Query(ctx,
		`SELECT table_name FROM information_schema.tables
		 WHERE table_schema='public' AND table_type='BASE TABLE'
		   AND table_name <> 'schema_migrations'`) // golang-migrate's own version table, not a business table
	if err != nil {
		t.Fatalf("list tables: %v", err)
	}
	defer rows.Close()
	got := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		got[name] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{}
	for _, name := range wantTables {
		want[name] = true
	}
	var missing, extra []string
	for name := range want {
		if !got[name] {
			missing = append(missing, name)
		}
	}
	for name := range got {
		if !want[name] {
			extra = append(extra, name)
		}
	}
	sort.Strings(missing)
	sort.Strings(extra)
	if len(missing) > 0 || len(extra) > 0 {
		t.Fatalf("table inventory drifted from docs/05 §1: missing=%v extra=%v", missing, extra)
	}

	// P11 capacity: correlation lookups BY INSTANCE must stay indexed (0022).
	// Without it CorrelationNodes seq-scans incident_alerts once per firing
	// alert — measured 37.2s at 34k rows vs the 5s pg_statement_timeout, so the
	// 30s correlation pass failed with SQLSTATE 57014 under load.
	var idx string
	if err := pool.QueryRow(ctx,
		`SELECT indexname FROM pg_indexes
		 WHERE schemaname='public' AND tablename='incident_alerts'
		   AND indexname='idx_incident_alerts_instance'`).Scan(&idx); err != nil {
		t.Fatalf("incident_alerts lookup index missing (migration 0022): %v", err)
	}
}

// TestAlertSourceRoundTrip covers the docs/13 BASE-005 evidence item "one
// source record insert/query": insert a registered source, read it back,
// and prove the primary key rejects a duplicate registration.
func TestAlertSourceRoundTrip(t *testing.T) {
	dsn := testenv.StartPostgres(t)
	dir := absMigrations(t)
	if _, err := Up(dsn, dir); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool: %v", err)
	}
	defer pool.Close()

	tenantID := uuid.New()
	sourceID := uuid.New()
	const insert = `
		INSERT INTO alert_sources
			(tenant_id, source_id, name, source_type, vendor_version, adapter_version, cluster_id)
		VALUES ($1, $2, $3, 'deepflow', 'v7.2.3', 'v0.1.0', 'cluster-a')`
	if _, err := pool.Exec(ctx, insert, tenantID, sourceID, "deepflow-prod"); err != nil {
		t.Fatalf("insert source: %v", err)
	}

	var name, sourceType, vendorVersion string
	var enabled bool
	err = pool.QueryRow(ctx,
		`SELECT name, source_type, vendor_version, enabled
		 FROM alert_sources WHERE tenant_id=$1 AND source_id=$2`,
		tenantID, sourceID,
	).Scan(&name, &sourceType, &vendorVersion, &enabled)
	if err != nil {
		t.Fatalf("query source: %v", err)
	}
	if name != "deepflow-prod" || sourceType != "deepflow" || vendorVersion != "v7.2.3" || !enabled {
		t.Fatalf("round-trip mismatch: name=%q type=%q vendor=%q enabled=%v",
			name, sourceType, vendorVersion, enabled)
	}

	// Duplicate registration must be rejected by the composite primary key.
	if _, err := pool.Exec(ctx, insert, tenantID, sourceID, "deepflow-prod-dup"); err == nil {
		t.Fatal("duplicate (tenant_id, source_id) insert must fail on primary key")
	}
}

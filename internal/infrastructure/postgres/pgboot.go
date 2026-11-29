// pgboot.go holds the shared PG bootstrap helpers for the cmd/ binaries —
// the pool-open and readiness-check blocks every binary used to copy.
package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/example/alert-platform/internal/infrastructure/platform"
)

// OpenPoolFromConfig opens the shared pool with the config's timeout knobs.
func OpenPoolFromConfig(ctx context.Context, cfg *platform.Config) (*pgxpool.Pool, error) {
	return OpenPool(ctx, cfg.PGDSN, cfg.PGPoolMaxConns,
		platform.ParseDurationOr(cfg.PGStatementTimeout, 5*time.Second),
		platform.ParseDurationOr(cfg.PGLockTimeout, 2*time.Second),
		platform.ParseDurationOr(cfg.PGIdleTxTimeout, 30*time.Second))
}

// RegisterPGCheck wires the standard 2s-timeout postgres ping readiness check.
func RegisterPGCheck(pool *pgxpool.Pool) {
	platform.RegisterRuntimeCheck("postgres", func(ctx context.Context) error {
		pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		return pool.Ping(pingCtx)
	})
}

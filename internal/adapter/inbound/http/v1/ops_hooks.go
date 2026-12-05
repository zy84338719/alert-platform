// ops_hooks.go holds the wiring hooks for the governance/quality surfaces
// (P12-010): the IDL handlers in policy_service.go call these function vars,
// cmd binds them to the postgres/application implementations. Keeping the vars
// in one file makes the wiring surface explicit — no routes live here.
package v1

import (
	"context"
	"time"

	"github.com/example/alert-platform/internal/application/policycheck"
	"github.com/example/alert-platform/internal/application/policysim"
	"github.com/example/alert-platform/internal/application/quality"
	"github.com/example/alert-platform/internal/application/rollout"
)

// PolicyRevisionList is bound by cmd wiring (postgres.PolicyStore.PolicyRevisions).
var PolicyRevisionList func(ctx context.Context, tenantID, objectType, objectID string, limit int) ([]map[string]any, error)

// SetPolicyRevisionList binds the revision reader.
func SetPolicyRevisionList(fn func(ctx context.Context, tenantID, objectType, objectID string, limit int) ([]map[string]any, error)) {
	PolicyRevisionList = fn
}

// PolicySimulator is bound by cmd wiring (policysim.Service.Simulate).
var PolicySimulator func(ctx context.Context, tenantID string, from, to time.Time, limit int) (*policysim.Report, error)

// SetPolicySimulator binds the simulator.
func SetPolicySimulator(fn func(ctx context.Context, tenantID string, from, to time.Time, limit int) (*policysim.Report, error)) {
	PolicySimulator = fn
}

// PolicyValidator is bound by cmd wiring (policycheck.Service.Validate).
var PolicyValidator func(ctx context.Context, tenantID string) (*policycheck.Report, error)

// SetPolicyValidator binds the linter.
func SetPolicyValidator(fn func(ctx context.Context, tenantID string) (*policycheck.Report, error)) {
	PolicyValidator = fn
}

// PolicyNoise is bound by cmd wiring (quality.Service.Noise).
var PolicyNoise func(ctx context.Context, tenantID string, from, to time.Time) (*quality.NoiseReport, error)

// SetPolicyNoise binds the noise comparator.
func SetPolicyNoise(fn func(ctx context.Context, tenantID string, from, to time.Time) (*quality.NoiseReport, error)) {
	PolicyNoise = fn
}

// PolicyDailyList is bound by cmd wiring (quality.DailyService.Daily).
var PolicyDailyList func(ctx context.Context, tenantID string, from, to time.Time) ([]quality.DailyRow, error)

// SetPolicyDailyList binds the daily-rollup reader.
func SetPolicyDailyList(fn func(ctx context.Context, tenantID string, from, to time.Time) ([]quality.DailyRow, error)) {
	PolicyDailyList = fn
}

// PolicyDailyRollup is bound by cmd wiring (quality.DailyService.RollupDay).
var PolicyDailyRollup func(ctx context.Context, tenantID string, day time.Time) (*quality.DailyRow, error)

// SetPolicyDailyRollup binds the on-demand rollup.
func SetPolicyDailyRollup(fn func(ctx context.Context, tenantID string, day time.Time) (*quality.DailyRow, error)) {
	PolicyDailyRollup = fn
}

// Rollout hooks bound by cmd wiring (postgres.PolicyStore).
var (
	RolloutList    func(ctx context.Context, tenantID string) ([]rollout.Rollout, error)
	RolloutUpsert  func(ctx context.Context, actor string, ro *rollout.Rollout) (*rollout.Rollout, error)
	RolloutDelete  func(ctx context.Context, tenantID, policyID string) error
	RolloutPreview func(ctx context.Context, tenantID, policyID string, from, to time.Time) (*rollout.Preview, error)
)

// SetRolloutHooks binds the rollout store methods.
func SetRolloutHooks(
	list func(ctx context.Context, tenantID string) ([]rollout.Rollout, error),
	upsert func(ctx context.Context, actor string, ro *rollout.Rollout) (*rollout.Rollout, error),
	del func(ctx context.Context, tenantID, policyID string) error,
	preview func(ctx context.Context, tenantID, policyID string, from, to time.Time) (*rollout.Preview, error),
) {
	RolloutList, RolloutUpsert, RolloutDelete, RolloutPreview = list, upsert, del, preview
}

// parseDay accepts YYYY-MM-DD or RFC3339 (UTC date); empty is zero.
func parseDay(raw string) (time.Time, bool) {
	if raw == "" {
		return time.Time{}, true
	}
	if t, err := time.Parse("2006-01-02", raw); err == nil {
		return t.UTC(), true
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t.UTC().Truncate(24 * time.Hour), true
	}
	return time.Time{}, false
}

// parseRFC3339 parses an optional RFC3339 query/body value; empty is zero.
func parseRFC3339(raw string) (time.Time, bool) {
	if raw == "" {
		return time.Time{}, true
	}
	t, err := time.Parse(time.RFC3339, raw)
	return t, err == nil
}
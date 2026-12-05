// Package rollout implements the deterministic policy rollout gate (P12-007):
// a route can be gated to shadow (observe only), partial (selector + stable
// percent bucket) or full. The decision is a pure function of the rollout
// config and the alert's (cluster, source, fingerprint) — the same alert always
// lands in the same bucket, so a drill or replay is reproducible.
package rollout

import (
	"fmt"
	"hash/fnv"
	"time"
)

// Stages.
const (
	StageShadow  = "shadow"
	StagePartial = "partial"
	StageFull    = "full"
)

// Rollout is one gating config for a route policy.
type Rollout struct {
	TenantID  string    `json:"tenant_id"`
	PolicyID  string    `json:"policy_id"`
	Stage     string    `json:"stage"`
	Clusters  []string  `json:"clusters"`
	Sources   []string  `json:"sources"` // source ids (uuids)
	Percent   int       `json:"percent"` // 0..100, used by partial
	Version   int64     `json:"version"` // optimistic per-object sequence
	Actor     string    `json:"actor"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Preview is the affected-surface report for a rollout config.
type Preview struct {
	PolicyID  string   `json:"policy_id"`
	Stage     string   `json:"stage"`
	Percent   int      `json:"percent"`
	Matched   int      `json:"matched"`  // alerts matching the route's matchers
	Selected  int      `json:"selected"` // of those, admitted by the gate
	SampleIDs []string `json:"sample_ids"`
}

// ValidStage reports whether s is a known rollout stage.
func ValidStage(s string) bool {
	return s == StageShadow || s == StagePartial || s == StageFull
}

// Applies reports whether the rollout admits the route for one alert:
//   - full: always;
//   - partial: selector match AND stable percent bucket < percent;
//   - shadow: never (the caller records the would-be decision instead).
//
// Unknown stages fail closed (never admit), so a corrupted row degrades to
// "not active" instead of bypassing the gate.
func Applies(ro Rollout, clusterID, sourceID, fingerprint string) bool {
	switch ro.Stage {
	case StageFull:
		return true
	case StagePartial:
		return selectorMatches(ro, clusterID, sourceID) && Bucket(fingerprint) < ro.Percent
	default:
		return false
	}
}

// selectorMatches evaluates the rollout's cluster/source selector. Both lists
// empty = every alert; otherwise the alert must match any listed cluster OR
// source (union, documented).
func selectorMatches(ro Rollout, clusterID, sourceID string) bool {
	if len(ro.Clusters) == 0 && len(ro.Sources) == 0 {
		return true
	}
	for _, c := range ro.Clusters {
		if c != "" && c == clusterID {
			return true
		}
	}
	for _, s := range ro.Sources {
		if s != "" && s == sourceID {
			return true
		}
	}
	return false
}

// Bucket maps a fingerprint onto [0,100) with FNV-1a — stable across processes
// and deploys, independent of iteration order.
func Bucket(fingerprint string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(fingerprint))
	return int(h.Sum32() % 100)
}

// Validate checks one rollout config (used by the write path).
func Validate(ro Rollout) error {
	if !ValidStage(ro.Stage) {
		return fmt.Errorf("stage must be shadow|partial|full")
	}
	if ro.Percent < 0 || ro.Percent > 100 {
		return fmt.Errorf("percent must be within [0,100]")
	}
	// A partial 0% gate with no selector is legal but admits nothing; allow it
	// (operators typically stage shadow first, then widen).
	return nil
}

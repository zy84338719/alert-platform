// daily.go implements the alert-quality daily rollup (P12-008): one persisted
// row per tenant-day with the repeat-alert rate, suppression rate, unacked
// rate, MTTA/MTTR and a false-positive proxy. Inputs come from
// alert_transitions + notification_outbox + incidents(ack audit); the
// computation is pure so a timeline can be rolled up in tests without a DB.
package quality

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/oekit/logx"
)

// DailyRuleVersion stamps the metric definitions.
const DailyRuleVersion = "p12-008/v1"

// DayInputs are the raw aggregates for one tenant-day (store-computed).
type DayInputs struct {
	FiringTransitions       int
	DistinctFingerprints    int
	IncidentsCreated        int
	IncidentsCreatedAcked   int   // of the created-that-day cohort, ever acked
	IncidentsAcked          int   // acked THAT day (MTTA cohort)
	AckSecondsSum           int64 // Σ(ack_at - created_at) over incidents acked that day
	IncidentsClosed         int   // closed_at inside the day (MTTR cohort)
	IncidentsClosedUnacked  int
	CloseSecondsSum         int64 // Σ(closed_at - created_at) over incidents closed that day
	NotificationsTotal      int
	NotificationsSuppressed int
}

// DailyRow is the persisted, computed rollup.
type DailyRow struct {
	TenantID                string    `json:"tenant_id"`
	Day                     string    `json:"day"` // YYYY-MM-DD
	RuleVersion             string    `json:"rule_version"`
	FiringTransitions       int       `json:"firing_transitions"`
	DistinctFingerprints    int       `json:"distinct_fingerprints"`
	RepeatRate              float64   `json:"repeat_rate"`
	IncidentsCreated        int       `json:"incidents_created"`
	IncidentsAcked          int       `json:"incidents_acked"`
	UnackedRate             float64   `json:"unacked_rate"`
	MTTASeconds             int64     `json:"mtta_seconds"`
	IncidentsClosed         int       `json:"incidents_closed"`
	MTTRSeconds             int64     `json:"mttr_seconds"`
	NotificationsTotal      int       `json:"notifications_total"`
	NotificationsSuppressed int       `json:"notifications_suppressed"`
	SuppressRate            float64   `json:"suppress_rate"`
	FalsePositiveRate       float64   `json:"false_positive_rate"` // proxy: closed without ack
	ComputedAt              time.Time `json:"computed_at"`
}

// ComputeDaily turns raw aggregates into the rolled-up row.
//
// Definitions (documented, deterministic):
//
//	repeat_rate          = 1 - distinct_fingerprints / firing_transitions
//	                       (a fingerprint firing more than once in the day)
//	unacked_rate         = (incidents_created - created_acked) / incidents_created
//	mtta_seconds         = mean(ack_at - created_at) over incidents acked in the day
//	mttr_seconds         = mean(closed_at - created_at) over incidents closed in the day
//	suppress_rate        = suppressed / notifications_total
//	false_positive_rate  = incidents_closed_unacked / incidents_closed
//	                       (proxy: closed without anyone touching it)
func ComputeDaily(tenantID string, day time.Time, in DayInputs) DailyRow {
	row := DailyRow{
		TenantID: tenantID, Day: day.UTC().Format("2006-01-02"),
		RuleVersion:             DailyRuleVersion,
		FiringTransitions:       in.FiringTransitions,
		DistinctFingerprints:    in.DistinctFingerprints,
		IncidentsCreated:        in.IncidentsCreated,
		IncidentsAcked:          in.IncidentsAcked,
		IncidentsClosed:         in.IncidentsClosed,
		NotificationsTotal:      in.NotificationsTotal,
		NotificationsSuppressed: in.NotificationsSuppressed,
		ComputedAt:              time.Now().UTC(),
	}
	row.RepeatRate = rate1(in.FiringTransitions, in.FiringTransitions-in.DistinctFingerprints)
	row.UnackedRate = rate1(in.IncidentsCreated, in.IncidentsCreated-in.IncidentsCreatedAcked)
	if in.IncidentsAcked > 0 {
		row.MTTASeconds = in.AckSecondsSum / int64(in.IncidentsAcked)
	}
	if in.IncidentsClosed > 0 {
		row.MTTRSeconds = in.CloseSecondsSum / int64(in.IncidentsClosed)
	}
	row.SuppressRate = rate1(in.NotificationsTotal, in.NotificationsSuppressed)
	row.FalsePositiveRate = rate1(in.IncidentsClosed, in.IncidentsClosedUnacked)
	return row
}

// rate1 is numerator/denominator rounded to 4 decimals; 0/0 → 0.
func rate1(denominator, numerator int) float64 {
	if denominator <= 0 {
		return 0
	}
	return math.Round(float64(numerator)/float64(denominator)*10000) / 10000
}

// DailyStore is the persistence/aggregation port for the rollup.
type DailyStore interface {
	DayInputs(ctx context.Context, tenantID string, day time.Time) (DayInputs, error)
	UpsertDaily(ctx context.Context, row DailyRow) error
	ListDaily(ctx context.Context, tenantID string, from, to time.Time) ([]DailyRow, error)
	TenantsWithFiring(ctx context.Context, since time.Time) ([]string, error)
}

// DailyService builds and persists daily rollups.
type DailyService struct{ store DailyStore }

// NewDailyService builds the rollup service.
func NewDailyService(store DailyStore) *DailyService { return &DailyService{store: store} }

// RollupDay computes and upserts one tenant-day (idempotent).
func (s *DailyService) RollupDay(ctx context.Context, tenantID string, day time.Time) (*DailyRow, error) {
	if tenantID == "" {
		return nil, errors.New("tenant is required")
	}
	day = day.UTC().Truncate(24 * time.Hour)
	in, err := s.store.DayInputs(ctx, tenantID, day)
	if err != nil {
		return nil, fmt.Errorf("day inputs: %w", err)
	}
	row := ComputeDaily(tenantID, day, in)
	if err := s.store.UpsertDaily(ctx, row); err != nil {
		return nil, fmt.Errorf("upsert daily: %w", err)
	}
	return &row, nil
}

// RollupMissing computes yesterday and today for every tenant with recent
// firing activity (the hourly scheduler; upserts are idempotent).
func (s *DailyService) RollupMissing(ctx context.Context) (int, error) {
	now := time.Now().UTC()
	tenants, err := s.store.TenantsWithFiring(ctx, now.Add(-48*time.Hour))
	if err != nil {
		return 0, err
	}
	sort.Strings(tenants)
	done := 0
	for _, tenant := range tenants {
		for _, day := range []time.Time{now.Add(-24 * time.Hour).Truncate(24 * time.Hour), now.Truncate(24 * time.Hour)} {
			if _, err := s.RollupDay(ctx, tenant, day); err != nil {
				return done, err
			}
			done++
		}
	}
	return done, nil
}

// Daily lists persisted rollups in [from, to] (date-granular).
func (s *DailyService) Daily(ctx context.Context, tenantID string, from, to time.Time) ([]DailyRow, error) {
	if tenantID == "" {
		return nil, errors.New("tenant is required")
	}
	if to.IsZero() {
		to = time.Now().UTC()
	}
	if from.IsZero() {
		from = to.Add(-30 * 24 * time.Hour)
	}
	if to.Before(from) {
		return nil, errors.New("to must not be before from")
	}
	// Date-granular: from == to is a single-day query.
	return s.store.ListDaily(ctx, tenantID, from.UTC().Truncate(24*time.Hour), to.UTC())
}

// Run rolls up yesterday+today hourly until ctx is done. Upserts are
// idempotent, so replicas and missed ticks are harmless; a failure is logged
// and retried on the next tick.
func (s *DailyService) Run(ctx context.Context) error {
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	for {
		if _, err := s.RollupMissing(ctx); err != nil && ctx.Err() == nil {
			logx.CtxError(ctx, "quality daily rollup failed", logx.ErrKey, err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

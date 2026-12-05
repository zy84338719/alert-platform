// Package quality owns the alert-quality analytics (P12-008/009). This file
// implements the correlation noise-reduction comparison (P12-009): the same
// window is measured WITH correlation (actual incidents / notifications) and
// against the pre-INC-002 baseline (every firing alert opens its own 1:1
// incident and produces one default-channel notification). Read-only.
package quality

import (
	"context"
	"fmt"
	"math"
	"time"
)

// RuleVersion stamps reports: bump when the metric definitions change.
const RuleVersion = "p12-009/v1"

// MaxWindow bounds one comparison (daily rollups use smaller windows).
const MaxWindow = 7 * 24 * time.Hour

// NoiseReader is the read-only statistics surface (infrastructure/postgres).
type NoiseReader interface {
	// CountFiringAlerts counts distinct alert instances that entered firing.
	CountFiringAlerts(ctx context.Context, tenantID string, from, to time.Time) (int, error)
	// CountIncidentsWithFiring counts distinct incidents holding such alerts.
	CountIncidentsWithFiring(ctx context.Context, tenantID string, from, to time.Time) (int, error)
	// CountNotifications returns (total, suppressed) tasks created in the window.
	CountNotifications(ctx context.Context, tenantID string, from, to time.Time) (total, suppressed int, err error)
}

// NoiseReport is the windowed before/after comparison.
type NoiseReport struct {
	RuleVersion string    `json:"rule_version"`
	From        time.Time `json:"from"`
	To          time.Time `json:"to"`

	AlertsFiring int `json:"alerts_firing"`
	// Baseline assumes NO correlation: one incident per firing alert (the
	// pre-INC-002 1:1 model), one default notification per alert.
	BaselineIncidents         int     `json:"baseline_incidents"`
	Incidents                 int     `json:"incidents"`
	IncidentReductionRate     float64 `json:"incident_reduction_rate"`
	BaselineNotifications     int     `json:"baseline_notifications"`
	NotificationsTotal        int     `json:"notifications_total"`
	NotificationsSuppressed   int     `json:"notifications_suppressed"`
	NotificationReductionRate float64 `json:"notification_reduction_rate"`
}

// Service computes the comparison over its read port.
type Service struct{ reader NoiseReader }

// NewService builds the analytics service.
func NewService(reader NoiseReader) *Service { return &Service{reader: reader} }

// Noise compares the window with correlation against the 1:1 baseline.
func (s *Service) Noise(ctx context.Context, tenantID string, from, to time.Time) (*NoiseReport, error) {
	if tenantID == "" {
		return nil, fmt.Errorf("tenant is required")
	}
	if to.IsZero() {
		to = time.Now().UTC()
	}
	if from.IsZero() {
		from = to.Add(-24 * time.Hour)
	}
	if !to.After(from) {
		return nil, fmt.Errorf("to must be after from")
	}
	if to.Sub(from) > MaxWindow {
		return nil, fmt.Errorf("window exceeds %s", MaxWindow)
	}

	alerts, err := s.reader.CountFiringAlerts(ctx, tenantID, from, to)
	if err != nil {
		return nil, err
	}
	incidents, err := s.reader.CountIncidentsWithFiring(ctx, tenantID, from, to)
	if err != nil {
		return nil, err
	}
	total, suppressed, err := s.reader.CountNotifications(ctx, tenantID, from, to)
	if err != nil {
		return nil, err
	}

	r := &NoiseReport{
		RuleVersion: RuleVersion, From: from.UTC(), To: to.UTC(),
		AlertsFiring:      alerts,
		BaselineIncidents: alerts, Incidents: incidents,
		IncidentReductionRate: reduction(alerts, incidents),
		BaselineNotifications: alerts, NotificationsTotal: total,
		NotificationsSuppressed:   suppressed,
		NotificationReductionRate: reduction(alerts, total),
	}
	return r, nil
}

// reduction is 1 - current/baseline, rounded to 4 decimals; a zero baseline
// yields 0 (nothing to reduce). Negative values are preserved: they mean the
// pipeline produced MORE than the 1:1 baseline (a data-quality signal).
func reduction(baseline, current int) float64 {
	if baseline <= 0 {
		return 0
	}
	return math.Round((1-float64(current)/float64(baseline))*10000) / 10000
}

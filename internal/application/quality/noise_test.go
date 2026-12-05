package quality

import (
	"context"
	"testing"
	"time"
)

type fakeReader struct {
	alerts, incidents, total, suppressed int
	err                                  error
}

func (f *fakeReader) CountFiringAlerts(context.Context, string, time.Time, time.Time) (int, error) {
	return f.alerts, f.err
}
func (f *fakeReader) CountIncidentsWithFiring(context.Context, string, time.Time, time.Time) (int, error) {
	return f.incidents, f.err
}
func (f *fakeReader) CountNotifications(context.Context, string, time.Time, time.Time) (int, int, error) {
	return f.total, f.suppressed, f.err
}

func TestNoiseRates(t *testing.T) {
	base := time.Now().UTC().Add(-time.Hour)
	cases := []struct {
		name                  string
		alerts, inc, total    int
		wantIncidentReduction float64
		wantNotifyReduction   float64
	}{
		{"correlation halves incidents and notifications", 10, 5, 4, 0.5, 0.6},
		{"no alerts → zero rates", 0, 0, 0, 0, 0},
		{"no reduction", 3, 3, 3, 0, 0},
		{"more than baseline (negative, preserved)", 2, 3, 4, -0.5, -1},
	}
	for _, tc := range cases {
		rep, err := NewService(&fakeReader{alerts: tc.alerts, incidents: tc.inc, total: tc.total, suppressed: 1}).
			Noise(context.Background(), "t1", base, base.Add(time.Hour))
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if rep.IncidentReductionRate != tc.wantIncidentReduction || rep.NotificationReductionRate != tc.wantNotifyReduction {
			t.Fatalf("%s: rates = %v/%v, want %v/%v", tc.name,
				rep.IncidentReductionRate, rep.NotificationReductionRate, tc.wantIncidentReduction, tc.wantNotifyReduction)
		}
		if rep.BaselineIncidents != tc.alerts || rep.BaselineNotifications != tc.alerts {
			t.Fatalf("%s: baseline = %d/%d, want %d", tc.name, rep.BaselineIncidents, rep.BaselineNotifications, tc.alerts)
		}
		if rep.NotificationsSuppressed != 1 {
			t.Fatalf("%s: suppressed = %d, want 1", tc.name, rep.NotificationsSuppressed)
		}
	}
}

func TestNoiseValidation(t *testing.T) {
	svc := NewService(&fakeReader{})
	now := time.Now()
	if _, err := svc.Noise(context.Background(), "", now.Add(-time.Hour), now); err == nil {
		t.Fatal("empty tenant accepted")
	}
	if _, err := svc.Noise(context.Background(), "t1", now, now); err == nil {
		t.Fatal("empty window accepted")
	}
	if _, err := svc.Noise(context.Background(), "t1", now.Add(-MaxWindow-time.Minute), now); err == nil {
		t.Fatal("oversized window accepted")
	}
	// Zero window defaults to the last 24h.
	if _, err := svc.Noise(context.Background(), "t1", time.Time{}, time.Time{}); err != nil {
		t.Fatalf("defaults rejected: %v", err)
	}
}

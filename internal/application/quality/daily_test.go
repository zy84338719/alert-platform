package quality

import (
	"context"
	"reflect"
	"testing"
	"time"
)

var day = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

// P12-008 acceptance core: a given timeline rolls up to the expected
// MTTA/MTTR and rates.
func TestComputeDailyTimeline(t *testing.T) {
	in := DayInputs{
		FiringTransitions:       10,
		DistinctFingerprints:    8,
		IncidentsCreated:        5,
		IncidentsCreatedAcked:   3,
		IncidentsAcked:          4, // four acks landed that day
		AckSecondsSum:           400,
		IncidentsClosed:         6,
		IncidentsClosedUnacked:  2,
		CloseSecondsSum:         600,
		NotificationsTotal:      10,
		NotificationsSuppressed: 4,
	}
	row := ComputeDaily("t1", day, in)
	if row.Day != "2026-12-01" || row.RuleVersion != DailyRuleVersion {
		t.Fatalf("day/version = %s/%s", row.Day, row.RuleVersion)
	}
	cases := []struct {
		name string
		got  any
		want any
	}{
		{"repeat_rate", row.RepeatRate, 0.2},
		{"unacked_rate", row.UnackedRate, 0.4},
		{"mtta", row.MTTASeconds, int64(100)},
		{"mttr", row.MTTRSeconds, int64(100)},
		{"suppress_rate", row.SuppressRate, 0.4},
		{"false_positive_rate", row.FalsePositiveRate, 0.3333},
	}
	for _, tc := range cases {
		if tc.got != tc.want {
			t.Fatalf("%s = %v, want %v", tc.name, tc.got, tc.want)
		}
	}
	// Empty timeline: all zeros, no division panics.
	empty := ComputeDaily("t1", day, DayInputs{})
	if empty.RepeatRate != 0 || empty.MTTASeconds != 0 || empty.UnackedRate != 0 || empty.SuppressRate != 0 {
		t.Fatalf("empty rollup = %+v", empty)
	}
}

type fakeDailyStore struct {
	inputs  DayInputs
	tenants []string
	upserts []DailyRow
	err     error
}

func (f *fakeDailyStore) DayInputs(context.Context, string, time.Time) (DayInputs, error) {
	return f.inputs, f.err
}
func (f *fakeDailyStore) UpsertDaily(_ context.Context, row DailyRow) error {
	f.upserts = append(f.upserts, row)
	return f.err
}
func (f *fakeDailyStore) ListDaily(context.Context, string, time.Time, time.Time) ([]DailyRow, error) {
	return f.upserts, f.err
}
func (f *fakeDailyStore) TenantsWithFiring(context.Context, time.Time) ([]string, error) {
	return f.tenants, f.err
}

func TestRollupDayIsIdempotent(t *testing.T) {
	store := &fakeDailyStore{inputs: DayInputs{FiringTransitions: 2, DistinctFingerprints: 1}}
	svc := NewDailyService(store)
	first, err := svc.RollupDay(context.Background(), "t1", day)
	if err != nil {
		t.Fatal(err)
	}
	second, err := svc.RollupDay(context.Background(), "t1", day)
	if err != nil {
		t.Fatal(err)
	}
	// computed_at differs; everything else must be identical.
	first.ComputedAt, second.ComputedAt = time.Time{}, time.Time{}
	if !reflect.DeepEqual(*first, *second) {
		t.Fatalf("idempotent rollup differs:\n%+v\n%+v", *first, *second)
	}
	if first.RepeatRate != 0.5 {
		t.Fatalf("repeat rate = %v, want 0.5", first.RepeatRate)
	}
	if len(store.upserts) != 2 {
		t.Fatalf("upserts = %d, want 2", len(store.upserts))
	}
}

func TestRollupMissingCoversRecentTenants(t *testing.T) {
	store := &fakeDailyStore{tenants: []string{"t2", "t1"}}
	done, err := NewDailyService(store).RollupMissing(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if done != 4 { // two tenants × (yesterday, today)
		t.Fatalf("rolled up %d tenant-days, want 4", done)
	}
	for i, row := range store.upserts {
		if row.TenantID != "t1" && row.TenantID != "t2" {
			t.Fatalf("unexpected tenant %q", row.TenantID)
		}
		if i%2 == 1 && row.Day != time.Now().UTC().Format("2006-01-02") {
			t.Fatalf("second row per tenant is not today: %s", row.Day)
		}
	}
}

func TestDailyWindowValidation(t *testing.T) {
	svc := NewDailyService(&fakeDailyStore{})
	now := time.Now()
	if _, err := svc.Daily(context.Background(), "", now.Add(-24*time.Hour), now); err == nil {
		t.Fatal("empty tenant accepted")
	}
	// from == to is a valid single-day query; to before from is not.
	if _, err := svc.Daily(context.Background(), "t1", now, now); err != nil {
		t.Fatalf("single-day query rejected: %v", err)
	}
	if _, err := svc.Daily(context.Background(), "t1", now, now.Add(-24*time.Hour)); err == nil {
		t.Fatal("inverted window accepted")
	}
}

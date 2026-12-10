package escalation

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

type fakeStore struct {
	allow    bool
	acquires int
	scans    int
	cands    []EscalationCandidate
}

func (f *fakeStore) EscalatableIncidents(context.Context, time.Duration, int) ([]EscalationCandidate, error) {
	f.scans++
	return f.cands, nil
}
func (f *fakeStore) RecordEscalation(context.Context, EscalationCandidate, int64) error {
	return nil
}
func (f *fakeStore) AcquireLease(context.Context, string, time.Duration) (bool, error) {
	f.acquires++
	return f.allow, nil
}
func (f *fakeStore) ReleaseLease(context.Context, string) error { return nil }

// AUD-008：多副本单飞 —— 未持有租约的副本不得执行 escalation/correlation 扫描。
func TestSingleFlightGate(t *testing.T) {
	run := func(allow bool) *fakeStore {
		fs := &fakeStore{allow: allow}
		svc := NewService(fs, nil)
		svc.SetOwner("11111111-1111-1111-1111-111111111111")
		svc.SetTuning(time.Minute, 5*time.Millisecond)
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
		defer cancel()
		if err := svc.Run(ctx); err != nil {
			t.Fatal(err)
		}
		return fs
	}

	denied := run(false)
	if denied.acquires == 0 {
		t.Fatal("lease was never attempted")
	}
	if denied.scans != 0 {
		t.Fatalf("non-owner scanned %d times (single-flight broken)", denied.scans)
	}

	owner := run(true)
	if owner.scans == 0 {
		t.Fatal("lease owner never scanned")
	}
}

// fakeCorrelator returns a fixed merge count (the store.CorrelateOnce shape).
type fakeCorrelator int

func (f fakeCorrelator) CorrelateOnce(context.Context) (int, error) { return int(f), nil }

// R35: the correlation loop accounts merged alerts (observability input for
// the governance dashboards).
func TestCorrelationMergeMetric(t *testing.T) {
	before := testutil.ToFloat64(mergedTotal)
	svc := NewService(&fakeStore{}, fakeCorrelator(3))
	svc.RunOnce(context.Background())
	if got := testutil.ToFloat64(mergedTotal) - before; got != 3 {
		t.Fatalf("merged_total delta = %v, want 3", got)
	}
	// A zero/error pass must not move the counter.
	svc = NewService(&fakeStore{}, fakeCorrelator(0))
	svc.RunOnce(context.Background())
	if got := testutil.ToFloat64(mergedTotal) - before; got != 3 {
		t.Fatalf("merged_total delta after no-op pass = %v, want 3", got)
	}
}

// The ladder is bounded: a candidate already at MaxStage is skipped, so an
// incident nobody acknowledges cannot page forever (k3s43 reached stage 25).
func TestLadderStopsAtMaxStage(t *testing.T) {
	var recorded []int
	fs := &recordStore{cands: []EscalationCandidate{
		{IncidentID: "below", CurrentStage: MaxStage - 1},
		{IncidentID: "at-cap", CurrentStage: MaxStage},
		{IncidentID: "over-cap", CurrentStage: MaxStage + 12},
	}}
	svc := NewService(fs, nil)
	svc.RunOnce(context.Background())
	_ = recorded
	if len(fs.recorded) != 1 || fs.recorded[0] != "below" {
		t.Fatalf("only the below-cap candidate may escalate, got %v", fs.recorded)
	}
}

type recordStore struct {
	cands    []EscalationCandidate
	recorded []string
}

func (r *recordStore) EscalatableIncidents(context.Context, time.Duration, int) ([]EscalationCandidate, error) {
	return r.cands, nil
}
func (r *recordStore) RecordEscalation(_ context.Context, c EscalationCandidate, _ int64) error {
	r.recorded = append(r.recorded, c.IncidentID)
	return nil
}
func (r *recordStore) AcquireLease(context.Context, string, time.Duration) (bool, error) {
	return true, nil
}
func (r *recordStore) ReleaseLease(context.Context, string) error { return nil }

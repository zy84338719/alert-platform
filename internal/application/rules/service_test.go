package rules

import (
	"context"
	"errors"
	"testing"
	"time"

	eventv1 "github.com/example/alert-platform/gen/go/alert/event/v1"
	"github.com/example/alert-platform/internal/application/metricsquery"
)

func known(name string) bool { return name == "ingest_events_rate" || name == "consumer_lag" }

func TestValidateRejectsBadRules(t *testing.T) {
	base := Rule{Name: "n", Metric: "ingest_events_rate", Comparator: "gt", Threshold: 1, Severity: "WARNING"}
	cases := map[string]func(*Rule){
		"empty name":     func(r *Rule) { r.Name = " " },
		"unknown metric": func(r *Rule) { r.Metric = "raw_promql" },
		"bad comparator": func(r *Rule) { r.Comparator = "==" },
		"bad severity":   func(r *Rule) { r.Severity = "SEV1" },
		"for too big":    func(r *Rule) { r.ForSeconds = 7200 },
		"for below step": func(r *Rule) { r.ForSeconds = 5 },
	}
	for name, mutate := range cases {
		r := base
		mutate(&r)
		if err := Validate(&r, known); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: want ErrInvalid, got %v", name, err)
		}
	}
	if err := Validate(&base, known); err != nil {
		t.Fatalf("valid rule rejected: %v", err)
	}
}

func series(points ...[2]float64) metricsquery.Series {
	ps := make([][2]float64, 0, len(points))
	ps = append(ps, points...)
	return metricsquery.Series{Labels: map[string]string{}, Points: ps}
}

// judge is the whole verdict logic: worst series + sustained window.
func TestJudge(t *testing.T) {
	const step = 15 * time.Second
	r := &Rule{Comparator: "gt", Threshold: 1, ForSeconds: 30}

	// 3 trailing points over the line (45s >= 30s) → breach.
	res := metricsquery.Result{Series: []metricsquery.Series{
		series([2]float64{1, 5}, [2]float64{2, 5}, [2]float64{3, 5}),
	}}
	if v, breach, ok := judge(res, r, step); !ok || !breach || v != 5 {
		t.Fatalf("sustained breach: got value=%v breach=%v ok=%v", v, breach, ok)
	}

	// Only the last point breaches: not sustained for 30s.
	res = metricsquery.Result{Series: []metricsquery.Series{
		series([2]float64{1, 0}, [2]float64{2, 0}, [2]float64{3, 5}),
	}}
	if _, breach, ok := judge(res, r, step); !ok || breach {
		t.Fatalf("single-point spike must not breach with for=30s (breach=%v ok=%v)", breach, ok)
	}

	// No data: never invent a verdict.
	if _, _, ok := judge(metricsquery.Result{}, r, step); ok {
		t.Fatal("empty result must report ok=false")
	}

	// Worst series wins: any series over the line is a hit.
	res = metricsquery.Result{Series: []metricsquery.Series{
		series([2]float64{1, 0}, [2]float64{2, 0}, [2]float64{3, 0}),
		series([2]float64{1, 9}, [2]float64{2, 9}, [2]float64{3, 9}),
	}}
	if v, breach, _ := judge(res, r, step); !breach || v != 9 {
		t.Fatalf("worst series must decide: value=%v breach=%v", v, breach)
	}
}

type fakeStore struct{ list []*Rule }

func (f *fakeStore) Create(context.Context, *Rule) error { return nil }
func (f *fakeStore) List(context.Context, string) ([]*Rule, error) {
	return f.list, nil
}
func (f *fakeStore) SetEnabled(context.Context, string, string, bool) (*Rule, error) {
	return nil, nil
}
func (f *fakeStore) Delete(context.Context, string, string) error { return nil }
func (f *fakeStore) ListEnabled(context.Context) ([]*Rule, error) {
	return f.list, nil
}

type fakeQuery struct{ value float64 }

func (f *fakeQuery) Query(context.Context, string, string, bool, time.Time, time.Time, time.Duration) (metricsquery.Result, error) {
	return metricsquery.Result{Series: []metricsquery.Series{
		series([2]float64{1, f.value}, [2]float64{2, f.value}, [2]float64{3, f.value}),
	}}, nil
}

type fakeEmit struct{ signals []string }

func (f *fakeEmit) PushBatch(_ context.Context, _ string, evs []*eventv1.AlertEvent) (string, error) {
	for _, e := range evs {
		f.signals = append(f.signals, e.GetSignal().String())
	}
	return "ok", nil
}

// The engine emits FIRING while the breach holds, exactly one RESOLVED edge
// when it clears, and nothing while healthy — no per-tick event storm.
func TestEngineFiringThenResolved(t *testing.T) {
	ctx := context.Background()
	rule := &Rule{ID: "r1", TenantID: "t1", Name: "ingest stalled", Metric: "ingest_events_rate",
		Comparator: "lt", Threshold: 1, ForSeconds: 0, Severity: "WARNING", SourceID: "s1", ClusterID: "c1"}
	store := &fakeStore{list: []*Rule{rule}}
	emit := &fakeEmit{}
	q := &fakeQuery{value: 0} // 0 < 1 → breach
	e := NewEngine(store, q, emit, nil, "")

	e.RunOnce(ctx)
	if len(emit.signals) != 1 || emit.signals[0] != eventv1.EventSignal_EVENT_SIGNAL_FIRING.String() {
		t.Fatalf("want one FIRING, got %v", emit.signals)
	}

	emit.signals = nil
	q.value = 5 // recovered
	e.RunOnce(ctx)
	if len(emit.signals) != 1 || emit.signals[0] != eventv1.EventSignal_EVENT_SIGNAL_RESOLVED.String() {
		t.Fatalf("want one RESOLVED, got %v", emit.signals)
	}

	emit.signals = nil
	e.RunOnce(ctx) // stays healthy: no event
	if len(emit.signals) != 0 {
		t.Fatalf("healthy evaluation must emit nothing, got %v", emit.signals)
	}
}

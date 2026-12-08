package metricsquery

import (
	"encoding/json"
	"math"
	"testing"
)

// Prometheus answers NaN for histogram_quantile over empty buckets; the console
// then marshals the result, and encoding/json panics on NaN (500 to the user).
// finiteSeries must remove those points and drop emptied series.
func TestFiniteSeriesDropsNaN(t *testing.T) {
	in := []Series{
		{Labels: map[string]string{"a": "1"}, Points: [][2]float64{{1, 2}, {2, math.NaN()}, {3, 4}}},
		{Labels: map[string]string{"b": "2"}, Points: [][2]float64{{1, math.Inf(1)}}},
	}
	out := finiteSeries(in)
	if len(out) != 1 {
		t.Fatalf("want 1 surviving series, got %d", len(out))
	}
	if len(out[0].Points) != 2 {
		t.Fatalf("want NaN point dropped, got %v", out[0].Points)
	}
	if _, err := json.Marshal(out); err != nil {
		t.Fatalf("result must be JSON-encodable: %v", err)
	}
}

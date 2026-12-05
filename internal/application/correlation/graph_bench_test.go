package correlation

import (
	"fmt"
	"testing"
	"time"
)

// benchNodes builds a deterministic tenant snapshot: `total` pod alerts on
// `groups` distinct workloads (grouped => dense co-occurrence; groups==0 =>
// every alert unique => sparse). Starts stay inside the correlation window so
// the window check itself is exercised.
func benchNodes(total, groups int) []Node {
	nodes := make([]Node, total)
	for i := range nodes {
		labels := map[string]string{"namespace": "demo"}
		if groups > 0 {
			labels["workload"] = fmt.Sprintf("wl-%03d", i%groups)
		} else {
			labels["workload"] = fmt.Sprintf("wl-%05d", i)
		}
		nodes[i] = mkNode(
			fmt.Sprintf("i-%05d", i), "t1", "c1", "pod",
			fmt.Sprintf("uid-%05d", i),
			t0.Add(time.Duration(i)*50*time.Millisecond),
			labels, fmt.Sprintf("inc-%05d", i), true,
		)
	}
	return nodes
}

// BenchmarkPlanDenseGroups: 2000 alerts, every 10 sharing a workload — the
// realistic "one node hosting ~10 pods" shape.
func BenchmarkPlanDenseGroups(b *testing.B) {
	nodes := benchNodes(2000, 200)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		Plan(nodes)
	}
}

// BenchmarkPlanSparse: all-distinct alerts — v1's pairwise scan paid n²
// comparisons; the inverted index pays O(n). Sub-benchmarks match the
// pairwise reference sizes for an apples-to-apples comparison.
func BenchmarkPlanSparse(b *testing.B) {
	for _, n := range []int{2000, 5000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			nodes := benchNodes(n, 0)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				Plan(nodes)
			}
		})
	}
}

// BenchmarkPlanPairwiseReference is the pre-R35 baseline at rising sizes
// (the quadratic scan is too slow for the 5000-node shape): quantifies the
// win without hand-waving the extrapolation.
func BenchmarkPlanPairwiseReference(b *testing.B) {
	for _, n := range []int{500, 2000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			nodes := benchNodes(n, 0)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				planReference(nodes)
			}
		})
	}
}

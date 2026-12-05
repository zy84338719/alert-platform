// metrics.go: observability for the correlation loop (R35). The graph merges
// alerts silently otherwise — governance dashboards need the merge rate to
// judge whether correlation is actually reducing incident volume.
package escalation

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/example/alert-platform/internal/application/metricsutil"
)

var (
	registerOnce sync.Once
	mergedTotal  = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: "alert_platform", Subsystem: "correlation", Name: "merged_total",
		Help: "Alerts auto-correlated into an incident by the entity-UID graph.",
	})
)

// registerMetrics keeps idle correlation metrics out of binaries that never
// construct the escalation loop (same lazy pattern as notify/archive).
func registerMetrics() {
	registerOnce.Do(func() {
		metricsutil.Register(mergedTotal)
	})
}

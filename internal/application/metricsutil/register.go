// Package metricsutil centralizes the prometheus registration dance that
// every instrumentation site used to hand-roll: register into the oekit
// registry, tolerate AlreadyRegistered (double init across test binaries),
// panic on anything else (a broken collector must never go silent).
//
// Lives in the application layer because application packages may not import
// infrastructure, while infrastructure may import application (docs/02 §3).
package metricsutil

import (
	oekitmetrics "github.com/oekit/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

// Register registers collectors into the shared registry. An
// AlreadyRegisteredError is tolerated; any other failure panics.
func Register(cs ...prometheus.Collector) {
	for _, c := range cs {
		if err := oekitmetrics.Registry.Register(c); err != nil {
			if _, ok := err.(prometheus.AlreadyRegisteredError); !ok {
				panic(err)
			}
		}
	}
}

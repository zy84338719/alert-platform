package kafka

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/example/alert-platform/internal/infrastructure/testenv"
)

// AUD-013: readiness reflects broker reachability, not a cached topology.
// Regression for the stale-cache lie (found by scripts/drill_kafka_outage.sh):
// kafka-go's shared DefaultTransport serves Metadata from its cache and keeps
// a previously-known cluster state on refresh failure — Ping through it could
// not fail after the broker had ever been reachable. The probe must fail both
// when the broker was never up AND when it dies after warm-up.
func TestPingFailsWhenBrokerDiesAfterWarmup(t *testing.T) {
	brokers := testenv.StartKafka(t)

	// Transparent TCP proxy in front of the broker: closing it simulates the
	// broker dying from the producer's point of view (established conns die
	// with it), without touching the shared container.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var (
		mu    sync.Mutex
		conns []net.Conn
	)
	proxyDone := make(chan struct{})
	go func() {
		defer close(proxyDone)
		for {
			c, aerr := ln.Accept()
			if aerr != nil {
				return // listener closed: proxy torn down
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
			up, uerr := net.Dial("tcp", brokers[0])
			if uerr != nil {
				_ = c.Close()
				continue
			}
			mu.Lock()
			conns = append(conns, up)
			mu.Unlock()
			go func() { _, _ = io.Copy(up, c) }()
			go func() { _, _ = io.Copy(c, up) }()
		}
	}()
	killProxy := func() {
		_ = ln.Close()
		mu.Lock()
		for _, c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
		<-proxyDone
	}

	p := NewProducer([]string{ln.Addr().String()}, "ping-regression")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Warm-up: the broker answers through the proxy — Ping must pass.
	if err := p.Ping(ctx); err != nil {
		t.Fatalf("warm ping: %v", err)
	}

	// Broker "dies": the proxy drops every connection and refuses new ones.
	killProxy()

	// The regression: the shared-transport cache kept answering "ok" here
	// forever. The probe must report the outage promptly.
	pctx, pcancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer pcancel()
	err = p.Ping(pctx)
	if err == nil {
		t.Fatal("Ping returned nil after the broker died — readiness would lie (stale transport cache)")
	}
	t.Logf("post-outage ping error (expected): %v", err)
}

// AUD-013: a broker that was never reachable must fail the probe too.
func TestPingAgainstDeadBroker(t *testing.T) {
	p := NewProducer([]string{"127.0.0.1:19999"}, "probe-topic")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.Ping(ctx); err == nil {
		t.Fatal("Ping returned nil against a dead broker")
	}
}

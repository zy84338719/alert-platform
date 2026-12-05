package translate

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// P12-002 fixtures-first: the DeepFlow topology contract parses strictly and
// the sibling fixture file documents the payload shape for ARC-002.
func TestDeepFlowNetworkRelationsFixture(t *testing.T) {
	body, err := os.ReadFile(filepath.Join("..", "..", "..",
		"contracts/external/deepflow/v7.2.4/network_relations.example.json"))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	now := time.Now().UTC()
	edges, err := DeepFlowNetworkRelations(body, now)
	if err != nil {
		t.Fatalf("parse fixture: %v", err)
	}
	if len(edges) != 2 {
		t.Fatalf("edges = %d, want 2", len(edges))
	}
	if edges[0].ClusterID != "prod-studio" || edges[0].SrcUID != "pod-checkout-7f9c2" ||
		edges[0].DstUID != "pod-payments-5d8b1" || edges[0].Relation != "calls" ||
		edges[0].Protocol != "TCP" {
		t.Fatalf("edge[0] = %+v", edges[0])
	}
	if want := time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC); !edges[0].LastSeen.Equal(want) {
		t.Fatalf("edge[0].LastSeen = %v, want %v", edges[0].LastSeen, want)
	}
	if edges[1].Relation != "depends_on" {
		t.Fatalf("edge[1] = %+v", edges[1])
	}
}

func TestDeepFlowNetworkRelationsStrict(t *testing.T) {
	now := time.Now().UTC()
	if _, err := DeepFlowNetworkRelations([]byte(`{"schema_version":"other.v1","cluster_id":"c1","relations":[]}`), now); err == nil {
		t.Fatal("unknown schema_version accepted")
	}
	if _, err := DeepFlowNetworkRelations([]byte(`{"schema_version":"deepflow.network.v1","cluster_id":"","relations":[]}`), now); err == nil {
		t.Fatal("missing cluster_id accepted")
	}
	if _, err := DeepFlowNetworkRelations([]byte(`{"schema_version":"deepflow.network.v1","cluster_id":"c1","relations":[{"source_key":"","target_key":"b"}]}`), now); err == nil {
		t.Fatal("empty source_key accepted")
	}
	if _, err := DeepFlowNetworkRelations([]byte(`{"schema_version":"deepflow.network.v1","cluster_id":"c1","relations":[{"source_key":"a","target_key":"b","observed_at":"yesterday"}]}`), now); err == nil {
		t.Fatal("bad observed_at accepted")
	}
}

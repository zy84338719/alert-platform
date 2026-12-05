package correlation

import (
	"fmt"
	"math/rand"
	"reflect"
	"testing"
	"time"
)

var t0 = time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)

func mkNode(id, tenant, cluster, typ, uid string, at time.Time, labels map[string]string, incident string, solo bool) Node {
	return Node{
		Alert: Alert{
			InstanceID: id, TenantID: tenant, ClusterID: cluster,
			EntityType: typ, EntityUID: uid, StartedAt: at,
		},
		Labels:     labels,
		IncidentID: incident,
		Solo:       solo,
	}
}

func TestIdentityTokensClosedList(t *testing.T) {
	n := mkNode("a", "t1", "c1", "Container", "cid-1", t0, map[string]string{
		"container_hostname": "node-1", // closed list → host token
		"hostname":           "node-1", // same token, deduped
		"pod_uid":            "pod-9",  // closed list → pod token
		"trace_id":           "abc",    // unknown key: must never correlate
	}, "inc-1", true)
	got := IdentityTokens(n)
	want := []Token{
		{Kind: "container", Value: "cid-1"},
		{Kind: "host", Value: "node-1"},
		{Kind: "pod", Value: "cid-1"}, // container owns the pod namespace too
		{Kind: "pod", Value: "pod-9"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("IdentityTokens = %+v, want %+v", got, want)
	}
}

func TestEdgeRequiresSharedTokenAndWindow(t *testing.T) {
	base := mkNode("a", "t1", "c1", "pod", "p1", t0, nil, "inc-a", true)
	sameL3 := mkNode("b", "t1", "c1", "pod", "p1", t0.Add(9*time.Minute), nil, "inc-b", true)
	if Edge(base, sameL3) == nil {
		t.Fatal("same entity inside window must connect")
	}
	// Exactly one window apart is inclusive; one second more is not.
	edgeCase := mkNode("c", "t1", "c1", "pod", "p1", t0.Add(Window), nil, "inc-c", true)
	if Edge(base, edgeCase) == nil {
		t.Fatal("window boundary must be inclusive")
	}
	outside := mkNode("d", "t1", "c1", "pod", "p1", t0.Add(Window+time.Second), nil, "inc-d", true)
	if Edge(base, outside) != nil {
		t.Fatal("beyond the window must not connect")
	}
	// Cross-cluster / cross-tenant never connect, even with identical UIDs.
	otherCluster := mkNode("e", "t1", "c2", "pod", "p1", t0, nil, "inc-e", true)
	if Edge(base, otherCluster) != nil {
		t.Fatal("cross-cluster must not connect")
	}
	otherTenant := mkNode("f", "t2", "c1", "pod", "p1", t0, nil, "inc-f", true)
	if Edge(base, otherTenant) != nil {
		t.Fatal("cross-tenant must never connect")
	}
	// Non-identity labels (unknown keys) must not create edges.
	anonA := mkNode("g", "t1", "c1", "svc", "s1", t0, map[string]string{"id": "x"}, "inc-g", true)
	anonB := mkNode("h", "t1", "c1", "svc", "s2", t0, map[string]string{"id": "x"}, "inc-h", true)
	if Edge(anonA, anonB) != nil {
		t.Fatal("unknown label keys must not correlate")
	}
}

func TestPlanMergesHostAndContainer(t *testing.T) {
	nodeAlert := mkNode("n1", "t1", "c1", "node", "node-1", t0, nil, "inc-node", true)
	container := mkNode("c1", "t1", "c1", "container", "cid-1", t0.Add(5*time.Minute),
		map[string]string{"container_hostname": "node-1"}, "inc-ctr", true)
	ops := Plan([]Node{container, nodeAlert})
	if len(ops) != 1 {
		t.Fatalf("ops = %+v, want exactly one merge", ops)
	}
	if ops[0].InstanceID != "c1" || ops[0].AnchorIncident != "inc-node" {
		t.Fatalf("op = %+v, want c1 -> inc-node (earliest anchor)", ops[0])
	}
	wantEv := []Evidence{{Kind: "uid_graph", Value: "host:node-1"}, {Kind: "time_window", Value: "starts within " + Window.String()}}
	if !reflect.DeepEqual(ops[0].Evidence, wantEv) {
		t.Fatalf("evidence = %+v, want %+v", ops[0].Evidence, wantEv)
	}
}

func TestPlanTransitiveChain(t *testing.T) {
	// A(node-1) — B(podX on node-1) — C(podX); A and C share nothing directly.
	a := mkNode("a", "t1", "c1", "node", "node-1", t0, nil, "inc-a", true)
	b := mkNode("b", "t1", "c1", "container", "cid-b", t0.Add(time.Minute),
		map[string]string{"container_hostname": "node-1", "pod_uid": "podX"}, "inc-b", true)
	c := mkNode("c", "t1", "c1", "pod", "podX", t0.Add(2*time.Minute), nil, "inc-c", true)
	ops := Plan([]Node{a, b, c})
	if len(ops) != 2 {
		t.Fatalf("ops = %+v, want two merges (b, c into inc-a)", ops)
	}
	for _, op := range ops {
		if op.AnchorIncident != "inc-a" {
			t.Fatalf("op %+v anchored away from the earliest member", op)
		}
	}
	// c's direct edge is to b (pod:podX), not to the anchor: evidence must
	// still explain the chain.
	if ops[1].InstanceID != "c" {
		t.Fatalf("member order = %+v, want b then c", ops)
	}
	if ops[1].Evidence[0].Value != "pod:podX" {
		t.Fatalf("transitive evidence = %+v, want pod:podX", ops[1].Evidence)
	}
}

func TestPlanNeverMovesSharedIncidentAlerts(t *testing.T) {
	anchor1 := mkNode("a1", "t1", "c1", "pod", "p1", t0, nil, "inc-shared", false)
	anchor2 := mkNode("a2", "t1", "c1", "pod", "p1", t0.Add(time.Minute), nil, "inc-shared-2", false)
	cand := mkNode("c1", "t1", "c1", "pod", "p1", t0.Add(2*time.Minute), nil, "inc-c", true)
	ops := Plan([]Node{anchor1, anchor2, cand})
	if len(ops) != 1 || ops[0].InstanceID != "c1" || ops[0].AnchorIncident != "inc-shared" {
		t.Fatalf("ops = %+v, want only c1 -> inc-shared", ops)
	}
}

func TestPlanDeterministicAndOrderIndependent(t *testing.T) {
	nodes := []Node{
		mkNode("a", "t1", "c1", "node", "node-1", t0, nil, "inc-a", true),
		mkNode("b", "t1", "c1", "container", "cid-b", t0.Add(time.Minute),
			map[string]string{"container_hostname": "node-1"}, "inc-b", true),
		mkNode("c", "t1", "c1", "pod", "p2", t0.Add(2*time.Minute), nil, "inc-c", true),
		mkNode("d", "t1", "c1", "pod", "p2", t0.Add(3*time.Minute), nil, "inc-d", true),
		mkNode("e", "t1", "c1", "node", "node-9", t0.Add(4*time.Minute), nil, "inc-e", true),
	}
	first := Plan(nodes)
	second := Plan(nodes)
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("replay differs:\n%+v\n%+v", first, second)
	}
	rev := make([]Node, len(nodes))
	for i := range nodes {
		rev[len(nodes)-1-i] = nodes[i]
	}
	if !reflect.DeepEqual(first, Plan(rev)) {
		t.Fatalf("plan depends on input order:\n%+v\n%+v", first, Plan(rev))
	}
	// Every merge aborts loudly if evidence is missing; assert shape here.
	for _, op := range first {
		if len(op.Evidence) < 2 {
			t.Fatalf("op without uid_graph+time_window evidence: %+v", op)
		}
		if op.AnchorIncident == "" {
			t.Fatalf("op without anchor incident: %+v", op)
		}
	}
}

func TestPlanNoIncidentNoMerge(t *testing.T) {
	a := mkNode("a", "t1", "c1", "pod", "p1", t0, nil, "", true)
	b := mkNode("b", "t1", "c1", "pod", "p1", t0.Add(time.Minute), nil, "", true)
	if ops := Plan([]Node{a, b}); len(ops) != 0 {
		t.Fatalf("ops = %+v, want none (no incident to merge into)", ops)
	}
}

// R35: label-derived pod/workload/service names are namespace-scoped — two
// "api" workloads in different namespaces must never merge; the scope also
// fails closed (known vs unknown namespace does not match).
func TestNamespaceScopedParentTokens(t *testing.T) {
	podA := mkNode("a", "t1", "c1", "pod", "uid-a", t0,
		map[string]string{"workload": "api", "namespace": "demo"}, "inc-a", true)
	podB := mkNode("b", "t1", "c1", "pod", "uid-b", t0.Add(time.Minute),
		map[string]string{"workload": "api", "namespace": "prod"}, "inc-b", true)
	if Edge(podA, podB) != nil {
		t.Fatal("same workload name in different namespaces must not connect")
	}
	// Same namespace still connects (the "ns" alias is honoured too).
	podC := mkNode("c", "t1", "c1", "pod", "uid-c", t0.Add(2*time.Minute),
		map[string]string{"workload": "api", "ns": "demo"}, "inc-c", true)
	ops := Plan([]Node{podA, podB, podC})
	if len(ops) != 1 || ops[0].InstanceID != "c" || ops[0].AnchorIncident != "inc-a" {
		t.Fatalf("ops = %+v, want only c -> inc-a (same namespace connects)", ops)
	}
	// Unknown namespace only matches unknown.
	podD := mkNode("d", "t1", "c1", "pod", "uid-d", t0,
		map[string]string{"workload": "api"}, "inc-d", true)
	podE := mkNode("e", "t1", "c1", "pod", "uid-e", t0.Add(time.Minute),
		map[string]string{"workload": "api"}, "inc-e", true)
	if Edge(podD, podE) == nil {
		t.Fatal("two namespace-unknown tokens with the same value must connect")
	}
	if Edge(podA, podD) != nil {
		t.Fatal("known vs unknown namespace must not connect")
	}
}

// planReference mirrors the pre-R35 pairwise grouping (all pairs, shared
// tokens + window + tenant/cluster) and shares assemble with Plan — it pins
// that the inverted-index rewrite is semantics-preserving.
func planReference(nodes []Node) []MergeOp {
	if len(nodes) < 2 {
		return nil
	}
	order := sortedOrder(nodes)
	tokens := make([][]Token, len(nodes))
	for i := range nodes {
		tokens[i] = IdentityTokens(nodes[i])
	}
	parent := make([]int, len(order))
	for i := range parent {
		parent[i] = i
	}
	find := func(x int) int {
		for parent[x] != x {
			parent[x] = parent[parent[x]]
			x = parent[x]
		}
		return x
	}
	union := func(a, b int) {
		ra, rb := find(a), find(b)
		if ra == rb {
			return
		}
		if ra < rb {
			parent[rb] = ra
		} else {
			parent[ra] = rb
		}
	}
	for i := 0; i < len(order); i++ {
		for j := i + 1; j < len(order); j++ {
			a, b := nodes[order[i]], nodes[order[j]]
			if a.TenantID != b.TenantID || a.ClusterID != b.ClusterID {
				continue
			}
			if !withinWindow(a.StartedAt, b.StartedAt) {
				continue
			}
			if len(sharedTokens(tokens[order[i]], tokens[order[j]])) > 0 {
				union(i, j)
			}
		}
	}
	components := map[int][]int{}
	for pos := range order {
		r := find(pos)
		components[r] = append(components[r], pos)
	}
	return assemble(nodes, order, tokens, nil, components)
}

// TestPlanMatchesPairwiseReference fuzzes deterministic fixtures and requires
// the inverted-index plan to be byte-identical to the pairwise reference.
func TestPlanMatchesPairwiseReference(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	types := []string{"pod", "container", "node", "service", "workload", "", "POD"}
	for iter := 0; iter < 100; iter++ {
		n := 2 + rng.Intn(18)
		nodes := make([]Node, n)
		for i := range nodes {
			typ := types[rng.Intn(len(types))]
			labels := map[string]string{}
			if rng.Intn(2) == 0 {
				labels["container_hostname"] = fmt.Sprintf("host-%d", rng.Intn(3))
			}
			if rng.Intn(2) == 0 {
				labels["workload"] = fmt.Sprintf("wl-%d", rng.Intn(3))
			}
			if rng.Intn(2) == 0 {
				labels["namespace"] = []string{"demo", "prod"}[rng.Intn(2)]
			}
			cluster := []string{"c1", "c1", "c2"}[rng.Intn(3)]
			start := t0.Add(time.Duration(rng.Intn(25)) * time.Minute)
			nodes[i] = mkNode(fmt.Sprintf("i-%02d", i), "t1", cluster, typ,
				fmt.Sprintf("uid-%d", rng.Intn(8)), start, labels,
				fmt.Sprintf("inc-%d", rng.Intn(4)), rng.Intn(2) == 0)
		}
		got, want := Plan(nodes), planReference(nodes)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("iter %d: inverted-index plan diverged from pairwise reference\ngot:  %+v\nwant: %+v\nnodes: %+v",
				iter, got, want, nodes)
		}
	}
}

// P12-002: a DeepFlow topology edge connects two DISTINCT entity UIDs as
// network evidence; it respects cluster and the alert window, and a merge that
// has no uid-graph overlap is impossible without it.
func TestNetworkEdgesConnectDistinctEntities(t *testing.T) {
	a := mkNode("a", "t1", "c1", "pod", "uid-a", t0, nil, "inc-a", true)
	b := mkNode("b", "t1", "c1", "pod", "uid-b", t0.Add(5*time.Minute), nil, "inc-b", true)
	if ops := Plan([]Node{a, b}); len(ops) != 0 {
		t.Fatalf("merged without topology evidence: %+v", ops)
	}
	edge := NetworkEdge{ClusterID: "c1", SrcUID: "uid-a", DstUID: "uid-b", Relation: "calls", Protocol: "TCP", LastSeen: t0}
	ops := PlanWithEdges([]Node{a, b}, []NetworkEdge{edge})
	if len(ops) != 1 || ops[0].InstanceID != "b" || ops[0].AnchorIncident != "inc-a" {
		t.Fatalf("ops = %+v, want b -> inc-a", ops)
	}
	found := false
	for _, ev := range ops[0].Evidence {
		if ev.Kind == "network_edge" {
			found = true
			if ev.Value != "calls:uid-a->uid-b(TCP)" {
				t.Fatalf("network evidence = %q", ev.Value)
			}
		}
	}
	if !found {
		t.Fatalf("no network_edge evidence in %+v", ops[0].Evidence)
	}
	// Cross-cluster edges must not connect (topology is cluster-scoped).
	other := edge
	other.ClusterID = "c2"
	if ops := PlanWithEdges([]Node{a, b}, []NetworkEdge{other}); len(ops) != 0 {
		t.Fatalf("cross-cluster edge merged: %+v", ops)
	}
	// The ALERT window still applies: starts 20m apart cannot merge.
	c := mkNode("c", "t1", "c1", "pod", "uid-c", t0.Add(20*time.Minute), nil, "inc-c", true)
	ac := NetworkEdge{ClusterID: "c1", SrcUID: "uid-a", DstUID: "uid-c", Relation: "calls", LastSeen: t0}
	if ops := PlanWithEdges([]Node{a, c}, []NetworkEdge{ac}); len(ops) != 0 {
		t.Fatalf("out-of-window edge merged: %+v", ops)
	}
}

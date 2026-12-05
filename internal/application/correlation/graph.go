// graph.go implements the deterministic entity-UID correlation graph
// (P12-001): every firing alert carries a set of identity tokens — its own L3
// entity plus parent UIDs carried by a closed list of labels (host / pod /
// workload / service). Two alerts inside the same tenant+cluster are connected
// when their token sets intersect AND their start times fall inside the same
// window. Connected components are merged into one incident, anchored at the
// deterministically earliest member. No scores, no heuristics, no model: the
// same input always yields the same plan (replayable).
//
// Scaling (R35): grouping runs on an inverted index (token → nodes) instead of
// pairwise scans, so cost follows genuine co-occurrence rather than n². The
// assembly step is shared with the pairwise reference implementation in the
// tests, which pins the equivalence.
//
// Namespace scope (R35): label-derived pod/workload/service values are scoped
// by the alert's namespace label ("namespace"/"ns"), because bare names are
// only unique inside a namespace — two "api" deployments in different
// namespaces must never merge. Own entity tokens stay unscoped: entity_uid is
// the platform-wide UID contract, not a name.
package correlation

import (
	"sort"
	"strings"
	"time"
)

// RuleVersion stamps every auto correlation decision row: bump it whenever the
// graph rules change, so a stored decision stays explainable by the rules of
// its time (part of the replayability contract).
const RuleVersion = "p12-001/v1"

// NetworkEdge is one topology fact connecting two entity UIDs (P12-002): a
// dependency/adjacency observed by DeepFlow, consumed as correlation evidence.
// Edges are cluster-scoped; LastSeen bounds how old a topology fact may be.
type NetworkEdge struct {
	ClusterID string    `json:"cluster_id"`
	SrcUID    string    `json:"src_uid"`
	DstUID    string    `json:"dst_uid"`
	Relation  string    `json:"relation"` // calls | depends_on | relates
	Protocol  string    `json:"protocol"` // TCP/UDP/… (optional)
	LastSeen  time.Time `json:"last_seen"`
}

// TopologyTTL bounds how old a network relation may be and still count as
// evidence (dependencies persist, but not forever).
const TopologyTTL = time.Hour

// Node is one firing alert with its label set (graph input).
type Node struct {
	Alert
	Labels     map[string]string
	IncidentID string // incident the alert currently belongs to (may be "")
	Solo       bool   // candidate: its incident is the solo 1:1 shell
}

// Token is one deterministic identity claim carried by an alert. Kind is a
// semantic namespace (entity|host|pod|workload|service), so a label value can
// never match an unrelated entity type by accident.
type Token struct {
	Kind  string
	Value string
}

// labelTokenKeys maps label keys onto identity-token kinds. This list is
// CLOSED on purpose: unknown labels never correlate (a random "id" label must
// not merge unrelated alerts). HUATUO container alerts carry their node name
// as container_hostname; vendors that expose parent UIDs add them here.
var labelTokenKeys = map[string]string{
	"container_hostname": "host",
	"node":               "host",
	"host":               "host",
	"hostname":           "host",
	"pod":                "pod",
	"pod_uid":            "pod",
	"workload":           "workload",
	"workload_uid":       "workload",
	"deployment":         "workload",
	"statefulset":        "workload",
	"daemonset":          "workload",
	"job":                "workload",
	"cronjob":            "workload",
	"service":            "service",
	"service_id":         "service",
	"service_uid":        "service",
}

// namespaceScopedKinds are label kinds whose values are bare names: they are
// only unique inside a namespace, so the token value carries the scope.
var namespaceScopedKinds = map[string]bool{"pod": true, "workload": true, "service": true}

// hostishKinds are entity types whose UID IS a host name (HUATUO node alerts
// use the hostname as UID; container alerts reference it via
// container_hostname), so they also claim the shared host token namespace.
var hostishKinds = map[string]bool{"node": true, "host": true, "instance": true}

// podishKinds are entity types that denote a pod/container workload; they
// also claim the pod token namespace so cross-vendor pod identifiers of the
// same value can match.
var podishKinds = map[string]bool{"pod": true, "container": true}

// nodeNamespace resolves the alert's namespace scope from its labels ("" =
// unknown: such tokens only match other namespace-unknown tokens).
func nodeNamespace(labels map[string]string) string {
	for _, k := range []string{"namespace", "ns"} {
		if v := strings.TrimSpace(labels[k]); v != "" {
			return v
		}
	}
	return ""
}

// scopeValue prefixes a bare name with its namespace when known.
func scopeValue(ns, value string) string {
	if ns == "" {
		return value
	}
	return ns + "/" + value
}

// IdentityTokens returns the sorted, de-duplicated identity claims of a node:
// its own L3 entity (with host/pod aliases) plus every closed-list label that
// carries a parent UID.
func IdentityTokens(n Node) []Token {
	seen := map[Token]bool{}
	add := func(kind, value string) {
		value = strings.TrimSpace(value)
		if value == "" {
			return
		}
		seen[Token{Kind: kind, Value: value}] = true
	}
	kind := strings.ToLower(strings.TrimSpace(n.EntityType))
	if n.EntityUID != "" {
		add(kind, n.EntityUID)
		if hostishKinds[kind] {
			add("host", n.EntityUID)
		}
		if podishKinds[kind] {
			add("pod", n.EntityUID)
		}
	}
	ns := nodeNamespace(n.Labels)
	for k, v := range n.Labels {
		tk, ok := labelTokenKeys[strings.ToLower(k)]
		if !ok {
			continue
		}
		if namespaceScopedKinds[tk] {
			add(tk, scopeValue(ns, strings.TrimSpace(v)))
			continue
		}
		add(tk, v)
	}
	out := make([]Token, 0, len(seen))
	for t := range seen {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return tokenLess(out[i], out[j]) })
	return out
}

// sharedTokens returns the token intersection of two sorted token lists.
func sharedTokens(a, b []Token) []Token {
	var out []Token
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] == b[j]:
			out = append(out, a[i])
			i++
			j++
		case tokenLess(a[i], b[j]):
			i++
		default:
			j++
		}
	}
	return out
}

func tokenLess(a, b Token) bool {
	if a.Kind != b.Kind {
		return a.Kind < b.Kind
	}
	return a.Value < b.Value
}

// withinWindow reports whether two start times fall inside the correlation
// window (inclusive, symmetric).
func withinWindow(a, b time.Time) bool {
	d := a.Sub(b)
	if d < 0 {
		d = -d
	}
	return d <= Window
}

// Edge reports the tokens connecting two nodes, if any. Same tenant and
// cluster are mandatory (cross-tenant is impossible by construction); one
// shared identity token plus the time window is required.
func Edge(a, b Node) []Token {
	if a.TenantID != b.TenantID || a.ClusterID != b.ClusterID {
		return nil
	}
	if !withinWindow(a.StartedAt, b.StartedAt) {
		return nil
	}
	return sharedTokens(IdentityTokens(a), IdentityTokens(b))
}

// MergeOp is one deterministic merge instruction: move InstanceID into
// AnchorIncident, recording Evidence.
type MergeOp struct {
	InstanceID     string
	AnchorIncident string
	Evidence       []Evidence
}

// Plan computes the deterministic merge plan. Connected components are built
// over ALL nodes (candidates and incident-backed anchors alike); every
// candidate (Solo) member is merged into its component's anchor incident.
//
// Anchor choice: the component member with the earliest StartedAt (ties broken
// by InstanceID) that currently belongs to an incident. Non-solo members are
// never moved — they already share an incident, and moving them could strand
// other observers. Components with two anchors from different incidents keep
// both and attach candidates to the deterministic earliest one (incident
// merging is deliberately out of scope).
//
// The output is ordered by (anchor StartedAt, anchor InstanceID, member
// StartedAt, member InstanceID) so replays are byte-identical.
func Plan(nodes []Node) []MergeOp { return PlanWithEdges(nodes, nil) }

// PlanWithEdges is Plan plus network-topology evidence (P12-002): an edge
// connects the alerts whose own entity UID is an endpoint (same cluster,
// alerts within the window). The dependency itself is timeless within
// TopologyTTL; the caller filters edges by LastSeen before calling.
func PlanWithEdges(nodes []Node, edges []NetworkEdge) []MergeOp {
	if len(nodes) < 2 {
		return nil
	}
	order := sortedOrder(nodes)
	tokens := make([][]Token, len(nodes))
	for i := range nodes {
		tokens[i] = IdentityTokens(nodes[i])
	}
	return assemble(nodes, order, tokens, networkIndex(edges), groupByTokens(nodes, order, tokens, edges))
}

// networkIndex keys edges by their two endpoints (both directions, cluster
// scoped) so assembly can render evidence deterministically.
func networkIndex(edges []NetworkEdge) map[string][]NetworkEdge {
	idx := map[string][]NetworkEdge{}
	for _, e := range edges {
		if e.SrcUID == "" || e.DstUID == "" {
			continue
		}
		idx[e.ClusterID+"|"+e.SrcUID] = append(idx[e.ClusterID+"|"+e.SrcUID], e)
		if e.SrcUID != e.DstUID {
			idx[e.ClusterID+"|"+e.DstUID] = append(idx[e.ClusterID+"|"+e.DstUID], e)
		}
	}
	return idx
}

// networkEvidence returns the rendered edges connecting two nodes (same
// cluster, own entity UIDs are the endpoints), sorted for determinism.
func networkEvidence(a, b Node, idx map[string][]NetworkEdge) []string {
	if idx == nil || a.ClusterID != b.ClusterID {
		return nil
	}
	seen := map[string]bool{}
	var out []string
	for _, e := range idx[a.ClusterID+"|"+a.EntityUID] {
		if (e.SrcUID == a.EntityUID && e.DstUID == b.EntityUID) ||
			(e.SrcUID == b.EntityUID && e.DstUID == a.EntityUID) {
			v := e.Relation + ":" + e.SrcUID + "->" + e.DstUID
			if e.Protocol != "" {
				v += "(" + e.Protocol + ")"
			}
			if !seen[v] {
				seen[v] = true
				out = append(out, v)
			}
		}
	}
	sort.Strings(out)
	return out
}

// sortedOrder returns node indexes ordered by (StartedAt, InstanceID) — the
// canonical order every component and operation is derived from.
func sortedOrder(nodes []Node) []int {
	order := make([]int, len(nodes))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(i, j int) bool { return lessNode(nodes[order[i]], nodes[order[j]]) })
	return order
}

// groupByTokens builds connected components through an inverted index: every
// token maps to the node positions carrying it, and only nodes sharing a token
// are considered for union. Positions are appended in canonical order, so the
// per-token window break is sound.
func groupByTokens(nodes []Node, order []int, tokens [][]Token, edges []NetworkEdge) map[int][]int {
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

	index := map[Token][]int{}
	for pos := range order {
		for _, t := range tokens[order[pos]] {
			index[t] = append(index[t], pos)
		}
	}
	for _, positions := range index {
		for a := 0; a < len(positions); a++ {
			na := nodes[order[positions[a]]]
			for b := a + 1; b < len(positions); b++ {
				nb := nodes[order[positions[b]]]
				// Starts are sorted: once nb is beyond na's window, every later
				// node sharing this token is too far for na as well.
				if nb.StartedAt.Sub(na.StartedAt) > Window {
					break
				}
				if na.TenantID != nb.TenantID || na.ClusterID != nb.ClusterID {
					continue
				}
				union(positions[a], positions[b])
			}
		}
	}

	// P12-002: topology edges union the alert pairs whose own entity UIDs are
	// the endpoints — same cluster and inside the alert window.
	if len(edges) > 0 {
		byUID := map[string][]int{}
		for pos := range order {
			n := nodes[order[pos]]
			if n.EntityUID == "" {
				continue
			}
			byUID[n.ClusterID+"|"+n.EntityUID] = append(byUID[n.ClusterID+"|"+n.EntityUID], pos)
		}
		for _, e := range edges {
			if e.ClusterID == "" || e.SrcUID == "" || e.DstUID == "" {
				continue
			}
			for _, a := range byUID[e.ClusterID+"|"+e.SrcUID] {
				for _, b := range byUID[e.ClusterID+"|"+e.DstUID] {
					if a == b {
						continue
					}
					na, nb := nodes[order[a]], nodes[order[b]]
					if na.TenantID != nb.TenantID || na.ClusterID != nb.ClusterID || !withinWindow(na.StartedAt, nb.StartedAt) {
						continue
					}
					union(a, b)
				}
			}
		}
	}

	components := map[int][]int{}
	for pos := range order {
		r := find(pos)
		components[r] = append(components[r], pos)
	}
	return components
}

// assemble turns components into merge operations. Roots and members are
// visited in canonical order, so the result is deterministic regardless of
// how the components were discovered (inverted index or pairwise reference).
func assemble(nodes []Node, order []int, tokens [][]Token, netIdx map[string][]NetworkEdge, components map[int][]int) []MergeOp {
	roots := make([]int, 0, len(components))
	for r := range components {
		roots = append(roots, r)
	}
	sort.Ints(roots)

	var ops []MergeOp
	for _, r := range roots {
		members := components[r] // appended in canonical order
		if len(members) < 2 {
			continue
		}
		anchorIdx := -1
		for _, pos := range members {
			if nodes[order[pos]].IncidentID != "" {
				anchorIdx = pos
				break
			}
		}
		if anchorIdx < 0 {
			continue // defensive: no incident to merge into
		}
		anchorNode := nodes[order[anchorIdx]]
		anchorTokens := tokens[order[anchorIdx]]
		for _, pos := range members {
			if pos == anchorIdx {
				continue
			}
			m := nodes[order[pos]]
			if !m.Solo {
				continue // already shares an incident — never move
			}
			shared := sharedTokens(anchorTokens, tokens[order[pos]])
			netEv := networkEvidence(anchorNode, m, netIdx)
			if len(shared) == 0 && len(netEv) == 0 {
				// Transitive member: collect evidence shared with any earlier
				// member so the report always explains the link chain.
				for _, earlier := range members {
					if earlier == pos {
						break
					}
					prev := nodes[order[earlier]]
					shared = append(shared, sharedTokens(tokens[order[earlier]], tokens[order[pos]])...)
					netEv = append(netEv, networkEvidence(prev, m, netIdx)...)
				}
				shared = dedupeTokens(shared)
				netEv = dedupeStrings(netEv)
			}
			if len(shared) == 0 && len(netEv) == 0 {
				continue // defensive: never merge without evidence
			}
			ops = append(ops, MergeOp{
				InstanceID:     m.InstanceID,
				AnchorIncident: anchorNode.IncidentID,
				Evidence:       evidenceFor(shared, netEv),
			})
		}
	}
	return ops
}

func lessNode(a, b Node) bool {
	if !a.StartedAt.Equal(b.StartedAt) {
		return a.StartedAt.Before(b.StartedAt)
	}
	return a.InstanceID < b.InstanceID
}

func dedupeTokens(in []Token) []Token {
	seen := map[Token]bool{}
	out := make([]Token, 0, len(in))
	for _, t := range in {
		if !seen[t] {
			seen[t] = true
			out = append(out, t)
		}
	}
	sort.Slice(out, func(i, j int) bool { return tokenLess(out[i], out[j]) })
	return out
}

// evidenceFor renders shared tokens and network edges as explainable evidence
// (stable order: uid_graph, network_edge, then the window).
func evidenceFor(tokens []Token, netEdges []string) []Evidence {
	ev := make([]Evidence, 0, len(tokens)+len(netEdges)+1)
	for _, t := range tokens {
		ev = append(ev, Evidence{Kind: "uid_graph", Value: t.Kind + ":" + t.Value})
	}
	for _, e := range netEdges {
		ev = append(ev, Evidence{Kind: "network_edge", Value: e})
	}
	ev = append(ev, Evidence{Kind: "time_window", Value: "starts within " + Window.String()})
	return ev
}

// dedupeStrings returns the sorted, de-duplicated strings.
func dedupeStrings(in []string) []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(in))
	for _, v := range in {
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	sort.Strings(out)
	return out
}

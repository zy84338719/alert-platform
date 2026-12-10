// Package upstreambridge turns an upstream vendor's alarm policies into platform events.
//
// Both DeepFlow CE and the Kylin Insights fork ship only the storage/query half of
// alerting: policy rows plus a ClickHouse alert_event table, with no component that
// evaluates thresholds. This package reads those policy rows, translates their
// query_params into ClickHouse SQL over the ext-metrics storage, applies the
// thresholds, and emits transitions as Alertmanager-shaped webhooks.
package upstreambridge

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// BT is the identifier quote used by the vendor's query parameters.
const BT = "`"

// EventLevel mirrors the vendor's event_level enum.
const (
	LevelCritical  = 1
	LevelError     = 2
	LevelWarning   = 3
	LevelNoData    = 4
	LevelRecovered = 5
	LevelInfo      = 6
)

// Policy is the subset of the vendor's alarm_policy row we evaluate.
type Policy struct {
	ID                int64
	Name              string
	QueryParams       string
	ThresholdCritical string
	ThresholdError    string
	ThresholdWarning  string
}

// QuerySpec is the self-describing query stored in query_params.
type QuerySpec struct {
	Database string `json:"DATABASE"`
	Table    string `json:"TABLE"`
	Interval int    `json:"interval"`
	Window   int    `json:"window_size"`
	Queries  []struct {
		Select  string `json:"SELECT"`
		Where   string `json:"WHERE"`
		GroupBy string `json:"GROUP_BY"`
	} `json:"QUERIES"`
}

var (
	aggRe   = regexp.MustCompile("(?i)(min|max|avg|sum|last|count)[(]" + BT + "([A-Za-z0-9_.-]+)" + BT + "[)]")
	tokenRe = regexp.MustCompile(BT + "([A-Za-z0-9_.-]+)" + BT)
	asRe    = regexp.MustCompile("(?is)^(.*?)[[:space:]]+as[[:space:]]+" + BT + "([A-Za-z0-9_.-]+)" + BT + "[[:space:]]*$")
)

// ParseSpec decodes query_params; a policy without QUERIES is not evaluable here.
func ParseSpec(raw string) (*QuerySpec, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, fmt.Errorf("empty query_params")
	}
	var s QuerySpec
	if err := json.Unmarshal([]byte(raw), &s); err != nil {
		return nil, err
	}
	if len(s.Queries) == 0 {
		return nil, fmt.Errorf("no QUERIES")
	}
	return &s, nil
}

func metricExpr(name string) string {
	return "metrics_float_values[indexOf(metrics_float_names, '" + strings.ReplaceAll(name, "'", "") + "')]"
}

func tagExpr(name string) string {
	return "tag_values[indexOf(tag_names, '" + strings.ReplaceAll(name, "'", "") + "')]"
}

// resolveToken maps a vendor identifier onto the ext-metrics array columns.
func resolveToken(name string) string {
	if i := strings.Index(name, ".metrics."); i >= 0 {
		return metricExpr(name[i+len(".metrics."):])
	}
	if strings.HasPrefix(name, "metrics.") {
		return metricExpr(strings.TrimPrefix(name, "metrics."))
	}
	if strings.HasPrefix(name, "tag.") {
		return tagExpr(strings.TrimPrefix(name, "tag."))
	}
	if i := strings.Index(name, ".tag."); i >= 0 {
		return tagExpr(name[i+len(".tag."):])
	}
	return name
}

func quoteIdent(s string) string { return BT + s + BT }

func sanitizeAlias(name string) string {
	if i := strings.Index(name, ".metrics."); i >= 0 {
		name = name[i+len(".metrics."):]
	} else if strings.HasPrefix(name, "metrics.") {
		name = strings.TrimPrefix(name, "metrics.")
	} else if strings.HasPrefix(name, "tag.") {
		name = strings.TrimPrefix(name, "tag.")
	}
	return regexp.MustCompile("[^A-Za-z0-9_]").ReplaceAllString(name, "_")
}

func translateSelect(sel string) string {
	expr := strings.TrimSpace(sel)
	alias := ""
	if m := asRe.FindStringSubmatch(expr); m != nil {
		expr, alias = m[1], m[2]
	}
	out := aggRe.ReplaceAllStringFunc(expr, func(m string) string {
		sub := aggRe.FindStringSubmatch(m)
		fn := strings.ToLower(sub[1])
		body := resolveToken(sub[2])
		if fn == "last" {
			return "argMax(" + body + ", time)"
		}
		return fn + "(" + body + ")"
	})
	out = tokenRe.ReplaceAllStringFunc(out, func(m string) string {
		return resolveToken(tokenRe.FindStringSubmatch(m)[1])
	})
	if alias != "" {
		out += " AS " + quoteIdent(sanitizeAlias(alias))
	}
	return out
}

func translateGroupBy(gb string) []string {
	var keys []string
	for _, part := range strings.Split(gb, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		keys = append(keys, sanitizeAlias(strings.Trim(part, BT)))
	}
	return keys
}

func expandWhere(where string) string {
	return tokenRe.ReplaceAllStringFunc(where, func(m string) string {
		return resolveToken(tokenRe.FindStringSubmatch(m)[1])
	})
}

func quoteString(s string) string {
	bs := string(rune(92))
	esc := strings.ReplaceAll(s, bs, bs+bs)
	esc = strings.ReplaceAll(esc, "'", bs+"'")
	return "'" + esc + "'"
}

// BuildSQL renders the policy query. Tag columns come first and the metric last,
// so callers read the value from the final field for any group-by shape.
func BuildSQL(spec *QuerySpec, database, table string) (string, []string, error) {
	q := spec.Queries[0]
	sel := translateSelect(q.Select)
	if sel == "" {
		return "", nil, fmt.Errorf("empty SELECT")
	}
	keys := translateGroupBy(q.GroupBy)
	var selects, groups []string
	for _, k := range keys {
		selects = append(selects, tagExpr(k)+" AS "+quoteIdent(k))
		groups = append(groups, quoteIdent(k))
	}
	selects = append(selects, sel)
	window := spec.Window
	if window < 1 {
		window = 1
	}
	interval := spec.Interval
	if interval <= 0 {
		interval = 60
	}
	conds := []string{fmt.Sprintf("time >= now() - %d", interval*window)}
	if spec.Table != "" {
		conds = append(conds, "virtual_table_name = "+quoteString(spec.Table))
	}
	if where := strings.TrimSpace(q.Where); where != "" && where != "1=1" {
		conds = append(conds, "("+expandWhere(where)+")")
	}
	sql := "SELECT " + strings.Join(selects, ", ") + " FROM " + quoteIdent(database) + "." + quoteIdent(table) + " WHERE " + strings.Join(conds, " AND ")
	if len(groups) > 0 {
		sql += " GROUP BY " + strings.Join(groups, ", ")
	}
	return sql, keys, nil
}

// Threshold is the vendor's {\"OP\":\">=\",\"VALUE\":70} shape.
type Threshold struct {
	Op    string  `json:"OP"`
	Value float64 `json:"VALUE"`
}

// ParseThreshold returns nil for an empty column.
func ParseThreshold(raw string) *Threshold {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var t Threshold
	if err := json.Unmarshal([]byte(raw), &t); err != nil {
		return nil
	}
	return &t
}

// Matches reports whether value trips the threshold; nil never matches.
func (t *Threshold) Matches(v float64) bool {
	if t == nil {
		return false
	}
	switch strings.TrimSpace(t.Op) {
	case ">=":
		return v >= t.Value
	case "<=":
		return v <= t.Value
	case ">":
		return v > t.Value
	case "<":
		return v < t.Value
	case "==", "=":
		return v == t.Value
	case "!=":
		return v != t.Value
	}
	return false
}

// LevelOf picks the highest severity whose threshold trips.
func LevelOf(value float64, critical, errThr, warn *Threshold) int {
	if critical.Matches(value) {
		return LevelCritical
	}
	if errThr.Matches(value) {
		return LevelError
	}
	if warn.Matches(value) {
		return LevelWarning
	}
	return LevelRecovered
}

// Sample is one evaluated group: tag values plus the metric.
type Sample struct {
	Tags  []string
	Value float64
}

// ParseTSV turns TabSeparated query output into samples.
func ParseTSV(out string, keyCount int) []Sample {
	var samples []Sample
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		fields := strings.Split(line, "\t")
		if len(fields) < keyCount+1 {
			continue
		}
		v, err := strconv.ParseFloat(strings.TrimSpace(fields[len(fields)-1]), 64)
		if err != nil {
			continue
		}
		samples = append(samples, Sample{Tags: fields[:keyCount], Value: v})
	}
	return samples
}

// TargetUID joins the group-by values into a stable identity.
func TargetUID(keys, values []string) string {
	if len(values) == 0 {
		return "global"
	}
	parts := make([]string, 0, len(values))
	for i, v := range values {
		k := ""
		if i < len(keys) {
			k = keys[i]
		}
		parts = append(parts, k+"="+v)
	}
	return strings.Join(parts, "|")
}

// SortedKeys returns map keys deterministically so state diffs stay stable.
func SortedKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

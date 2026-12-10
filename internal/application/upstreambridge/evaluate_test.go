package upstreambridge

import (
	"encoding/json"
	"strings"
	"testing"
)

// The vendor stores identifier quotes in its query parameters, so the JSON
// template below uses $B$ markers that are swapped for BT at run time.
func TestBuildSQLPlacesMetricLastAndFiltersVirtualTable(t *testing.T) {
	tpl := `{"DATABASE":"kylin_insights_tenant","TABLE":"kylin_insights_agent_monitor","interval":60,"window_size":5,"QUERIES":[{"SELECT":"Min($B$metrics.max_millicpus_ratio$B$)*100 AS $B$cpu_usage$B$","WHERE":"1=1","GROUP_BY":"$B$tag.host$B$"}]}`
	spec, err := ParseSpec(strings.ReplaceAll(tpl, "$B$", BT))
	if err != nil {
		t.Fatalf("ParseSpec: %v", err)
	}
	sql, keys, err := BuildSQL(spec, "kylin_insights_tenant", "kylin_insights_collector_local")
	if err != nil {
		t.Fatalf("BuildSQL: %v", err)
	}
	if len(keys) != 1 || keys[0] != "host" {
		t.Fatalf("keys = %v", keys)
	}
	if !strings.Contains(sql, "metrics_float_values[indexOf(metrics_float_names, 'max_millicpus_ratio')]") {
		t.Fatalf("metric not resolved: %s", sql)
	}
	if !strings.Contains(sql, "tag_values[indexOf(tag_names, 'host')]") {
		t.Fatalf("tag not resolved: %s", sql)
	}
	if !strings.Contains(sql, "virtual_table_name = 'kylin_insights_agent_monitor'") {
		t.Fatalf("virtual table filter missing: %s", sql)
	}
	if !strings.Contains(sql, "time >= now() - 300") {
		t.Fatalf("window wrong: %s", sql)
	}
	if strings.Index(sql, "cpu_usage") < strings.Index(sql, "tag_names, 'host'") {
		t.Fatalf("metric must be the last selected expression: %s", sql)
	}
}

func TestParseSpecRejectsPoliciesWithoutQueries(t *testing.T) {
	for _, raw := range []string{"", "{}", `{"PROM_SQL":"up"}`} {
		if _, err := ParseSpec(raw); err == nil {
			t.Fatalf("expected error for %q", raw)
		}
	}
}

func TestLevelOfPicksHighestSeverity(t *testing.T) {
	critical := ParseThreshold(`{"OP":">=","VALUE":90}`)
	warn := ParseThreshold(`{"OP":">=","VALUE":70}`)
	if got := LevelOf(95, critical, nil, warn); got != LevelCritical {
		t.Fatalf("95 => %d, want critical", got)
	}
	if got := LevelOf(80, critical, nil, warn); got != LevelWarning {
		t.Fatalf("80 => %d, want warning", got)
	}
	if got := LevelOf(10, critical, nil, warn); got != LevelRecovered {
		t.Fatalf("10 => %d, want recovered", got)
	}
	var nilThr *Threshold
	if nilThr.Matches(1) {
		t.Fatal("nil threshold must never match")
	}
}

func TestParseTSVUsesLastFieldAsValue(t *testing.T) {
	oneRow := "h1" + string(rune(9)) + "2.5"
	samples := ParseTSV(oneRow, 1)
	if len(samples) != 1 {
		t.Fatalf("samples = %d, want 1", len(samples))
	}
	if samples[0].Tags[0] != "h1" || samples[0].Value != 2.5 {
		t.Fatalf("sample = %+v", samples[0])
	}
	if got := ParseTSV("badrow", 1); len(got) != 0 {
		t.Fatalf("malformed row should be skipped, got %v", got)
	}
}

func TestAlertmanagerPayloadKeepsEpisodeStartOnResolve(t *testing.T) {
	ev := Event{PolicyID: 8, Policy: "p", Level: LevelRecovered, Value: 12,
		Keys: []string{"host"}, TagValues: []string{"h1"}, TargetUID: "host=h1", Time: 2000, EpisodeStart: 1000}
	body := AlertmanagerPayload([]Event{ev}, "kylin106", "kylin-insights", "kylin-insights-server")
	var payload struct {
		Alerts []struct {
			Status   string            `json:"status"`
			Labels   map[string]string `json:"labels"`
			StartsAt string            `json:"startsAt"`
		} `json:"alerts"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(payload.Alerts) != 1 {
		t.Fatalf("alerts = %d", len(payload.Alerts))
	}
	a := payload.Alerts[0]
	if a.Status != "resolved" {
		t.Fatalf("status = %s", a.Status)
	}
	if a.Labels["uid"] != "8|host=h1" {
		t.Fatalf("uid = %s", a.Labels["uid"])
	}
	if a.Labels["cluster"] != "kylin106" || a.Labels["severity"] != "warning" {
		t.Fatalf("labels = %v", a.Labels)
	}
	if a.StartsAt != "1970-01-01T00:16:40Z" {
		t.Fatalf("startsAt = %s, want the episode start", a.StartsAt)
	}
}

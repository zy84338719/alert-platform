package upstreambridge

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

// Config is the full upstream + platform wiring for one bridge run.
type Config struct {
	// MySQLPolicyDSN points at the vendor metadata database, e.g.
	// user:pass@tcp(host:3306)/deepflow?parseTime=true
	MySQLPolicyDSN string
	// PolicyTable is the fully qualified policy table, e.g. insights.alarm_policy
	PolicyTable string
	// ClickHouse HTTP endpoint and storage coordinates.
	CHURL      string
	CHUser     string
	CHPassword string
	CHDatabase string
	CHTable    string
	// CHPod routes queries through `kubectl exec` into the server pod;
	// CHContainer is its container name (default clickhouse).
	CHPod       string
	CHContainer string
	CHNamespace string
	// AlertEventTable is the vendor's alert_event table written back to
	// (empty disables write-back).
	AlertEventTable string
	// FlowTag write-back keeps the vendor UI's tag filters working
	// (empty prefix disables it).
	FlowTagDatabase string
	FlowTagPrefix   string
	// Platform push target (empty disables the push).
	PlatformURL   string
	PlatformToken string
	ClusterID     string
	Namespace     string
	Source        string
	// Behaviour.
	StatePath    string
	DryRun       bool
	RecoverAfter int
	RearmTicks   int
	TickSeconds  int
	Now          func() time.Time
	HTTP         *http.Client
}

// Defaults fills unset knobs so a partially configured bridge still works.
func (c *Config) Defaults() {
	if c.RecoverAfter <= 0 {
		c.RecoverAfter = 2
	}
	if c.RearmTicks <= 0 {
		c.RearmTicks = 3
	}
	if c.TickSeconds <= 0 {
		c.TickSeconds = 60
	}
	if c.Namespace == "" {
		c.Namespace = "kylin-insights"
	}
	if c.CHPod != "" && c.CHContainer == "" {
		c.CHContainer = "clickhouse"
	}
	if c.HTTP == nil {
		c.HTTP = &http.Client{Timeout: 20 * time.Second}
	}
	if c.Now == nil {
		c.Now = time.Now
	}
}

// LoadPolicies reads the enabled policies from the vendor metadata store.
func LoadPolicies(ctx context.Context, c *Config) ([]Policy, error) {
	db, err := sql.Open("mysql", c.MySQLPolicyDSN)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("mysql ping: %w", err)
	}
	q := "SELECT id, name, IFNULL(query_params,''), IFNULL(threshold_critical,''), " +
		"IFNULL(threshold_error,''), IFNULL(threshold_warning,'') FROM " + c.PolicyTable +
		" WHERE deleted = 0 AND state = 1 ORDER BY id"
	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Policy
	for rows.Next() {
		var pol Policy
		if err := rows.Scan(&pol.ID, &pol.Name, &pol.QueryParams, &pol.ThresholdCritical, &pol.ThresholdError, &pol.ThresholdWarning); err != nil {
			return nil, err
		}
		out = append(out, pol)
	}
	return out, rows.Err()
}

// QueryCH runs SQL against the vendor's ClickHouse. When CHPod is set the
// query runs through `kubectl exec` inside the server pod (the vendor's user
// config only allows the pod network, so a host-side HTTP call is rejected);
// otherwise it uses the HTTP interface.
func QueryCH(ctx context.Context, c *Config, sqlText string) (string, error) {
	if c.CHPod != "" {
		ns := c.CHNamespace
		if ns == "" {
			ns = "kylin-insights"
		}
		cmd := exec.CommandContext(ctx, "kubectl", "-n", ns, "exec", c.CHPod, "-c", c.CHContainer,
			"--", "clickhouse-client", "-q", sqlText)
		out, err := cmd.Output()
		if err != nil {
			if ee, ok := err.(*exec.ExitError); ok {
				return "", fmt.Errorf("clickhouse exec: %s", strings.TrimSpace(string(ee.Stderr)))
			}
			return "", err
		}
		return string(out), nil
	}
	// ClickHouse takes the statement as the request body; a form-encoded
	// "query=" parameter is not parsed and yields a 400 syntax error.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.CHURL, "/")+"/", strings.NewReader(sqlText))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	if c.CHUser != "" {
		req.SetBasicAuth(c.CHUser, c.CHPassword)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode/100 != 2 {
		return "", fmt.Errorf("clickhouse %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return string(body), nil
}

// State is the transition bookkeeping persisted between runs.
type State struct {
	Firing   map[string]Entry `json:"firing"`
	Miss     map[string]int   `json:"miss"`
	Cooldown map[string]int64 `json:"cooldown"`
	// SentFields / SentValues dedupe the flow_tag index writes.
	SentFields map[string]bool `json:"sent_fields,omitempty"`
	SentValues map[string]bool `json:"sent_values,omitempty"`
}

// Entry is one open episode.
type Entry struct {
	PolicyID  int64   `json:"policy_id"`
	Name      string  `json:"name"`
	Level     int     `json:"level"`
	FirstSeen int64   `json:"first_seen"`
	LastValue float64 `json:"last_value"`
}

// LoadState reads the state file; a missing file yields an empty state.
func LoadState(path string) (*State, error) {
	s := &State{Firing: map[string]Entry{}, Miss: map[string]int{}, Cooldown: map[string]int64{}}
	if path == "" {
		return s, nil
	}
	b, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	if len(b) == 0 {
		return s, nil
	}
	if err := json.Unmarshal(b, s); err != nil {
		return nil, err
	}
	if s.Firing == nil {
		s.Firing = map[string]Entry{}
	}
	if s.Miss == nil {
		s.Miss = map[string]int{}
	}
	if s.Cooldown == nil {
		s.Cooldown = map[string]int64{}
	}
	return s, nil
}

// SaveState writes the state atomically so a crash cannot truncate it.
func SaveState(path string, s *State) error {
	if path == "" {
		return nil
	}
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	if dir := filepath.Dir(path); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// Event is one emitted transition, ready for write-back and push.
type Event struct {
	PolicyID     int64
	Policy       string
	Level        int
	Value        float64
	Keys         []string
	TagValues    []string
	TargetUID    string
	Time         int64
	EpisodeStart int64
}

// AlertmanagerPayload renders the platform's documented webhook shape.
func AlertmanagerPayload(evs []Event, clusterID, namespace, source string) []byte {
	type amAlert struct {
		Status      string            `json:"status"`
		Labels      map[string]string `json:"labels"`
		Annotations map[string]string `json:"annotations"`
		StartsAt    string            `json:"startsAt"`
		EndsAt      string            `json:"endsAt"`
	}
	alerts := make([]amAlert, 0, len(evs))
	for _, e := range evs {
		status := "firing"
		if e.Level == LevelRecovered {
			status = "resolved"
		}
		host := ""
		for i, k := range e.Keys {
			if k == "host" && i < len(e.TagValues) {
				host = e.TagValues[i]
			}
		}
		labels := map[string]string{
			"alertname": e.Policy,
			"cluster":   clusterID,
			"namespace": namespace,
			"severity":  severityOf(e.Level),
			"uid":       fmt.Sprintf("%d|%s", e.PolicyID, e.TargetUID),
			"policy_id": fmt.Sprintf("%d", e.PolicyID),
			"host":      host,
			"instance":  defaultIfEmpty(host, source),
			"source":    source,
		}
		ends := "0001-01-01T00:00:00Z"
		if status == "resolved" {
			ends = time.Unix(e.Time, 0).UTC().Format(time.RFC3339)
		}
		alerts = append(alerts, amAlert{
			Status: status,
			Labels: labels,
			Annotations: map[string]string{
				"summary":      e.Policy + " (" + defaultIfEmpty(host, "global") + ")",
				"metric_value": fmt.Sprintf("%.3f", e.Value),
				"event_level":  fmt.Sprintf("%d", e.Level),
			},
			StartsAt: time.Unix(e.EpisodeStart, 0).UTC().Format(time.RFC3339),
			EndsAt:   ends,
		})
	}
	body, _ := json.Marshal(map[string]any{
		"version":  "4",
		"status":   "firing",
		"receiver": source,
		"alerts":   alerts,
	})
	return body
}

func severityOf(level int) string {
	switch level {
	case LevelCritical:
		return "critical"
	case LevelError:
		return "error"
	case LevelInfo:
		return "info"
	}
	return "warning"
}

func defaultIfEmpty(v, fallback string) string {
	if strings.TrimSpace(v) == "" {
		return fallback
	}
	return v
}

// Push sends one webhook batch to the platform ingest edge.
func Push(ctx context.Context, c *Config, evs []Event) (int, error) {
	if c.PlatformURL == "" || len(evs) == 0 {
		return 0, nil
	}
	body := AlertmanagerPayload(evs, c.ClusterID, c.Namespace, c.Source)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		strings.TrimRight(c.PlatformURL, "/")+"/ingest/external/alertmanager/v1/events", bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.PlatformToken)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)
	if resp.StatusCode/100 != 2 {
		return 0, fmt.Errorf("platform %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	return len(evs), nil
}

// WriteBack inserts the transitions into the vendor's own alert_event table so
// the native UI shows the same episodes.
func WriteBack(ctx context.Context, c *Config, evs []Event, nextID func() int64) error {
	if c.AlertEventTable == "" || len(evs) == 0 {
		return nil
	}
	var rows []string
	for _, e := range evs {
		tags := map[string]string{}
		for i, k := range e.Keys {
			if i < len(e.TagValues) {
				tags[k] = e.TagValues[i]
			}
		}
		tagJSON, _ := json.Marshal(tags)
		var names, values []string
		for _, k := range e.Keys {
			names = append(names, quoteString(k))
		}
		for _, v := range e.TagValues {
			values = append(values, quoteString(v))
		}
		rows = append(rows, fmt.Sprintf("(%d,%d,%d,1,%s,%.6f,%d,%s,[%s],[%s],[],[],%s,'',1,1)",
			e.Time, nextID(), e.PolicyID, quoteString(e.Policy), e.Value, e.Level,
			quoteString(string(tagJSON)), strings.Join(names, ","), strings.Join(values, ","), quoteString(e.TargetUID)))
	}
	cols := "time,_id,policy_id,policy_type,alert_policy,metric_value,event_level,target_tags," +
		"tag_string_names,tag_string_values,tag_int_names,tag_int_values,_target_uid,_query_region,team_id,user_id"
	sqlText := "INSERT INTO " + c.AlertEventTable + " (" + cols + ") VALUES " + strings.Join(rows, ", ")
	_, err := QueryCH(ctx, c, sqlText)
	return err
}

// Result summarises one run.
type Result struct {
	Policies  int `json:"policies"`
	Evaluated int `json:"evaluated"`
	Skipped   int `json:"skipped"`
	Events    int `json:"events"`
	Pushed    int `json:"pushed"`
	FlowTags  int `json:"flow_tags"`
	Firing    int `json:"firing"`
	Recovered int `json:"recovered"`
}

// Run evaluates every policy once and returns the run summary.
func Run(ctx context.Context, c *Config) (Result, error) {
	c.Defaults()
	res := Result{}
	policies, err := LoadPolicies(ctx, c)
	if err != nil {
		return res, err
	}
	res.Policies = len(policies)
	state, err := LoadState(c.StatePath)
	if err != nil {
		return res, err
	}
	now := c.Now().Unix()
	seen := map[string]struct{}{}
	var events []Event
	var evalErr []string
	for _, pol := range policies {
		spec, err := ParseSpec(pol.QueryParams)
		if err != nil {
			res.Skipped++
			continue
		}
		sqlText, keys, err := BuildSQL(spec, c.CHDatabase, c.CHTable)
		if err != nil {
			res.Skipped++
			continue
		}
		out, err := QueryCH(ctx, c, sqlText)
		if err != nil {
			evalErr = append(evalErr, fmt.Sprintf("policy %d: %v", pol.ID, err))
			continue
		}
		res.Evaluated++
		critical := ParseThreshold(pol.ThresholdCritical)
		errThr := ParseThreshold(pol.ThresholdError)
		warn := ParseThreshold(pol.ThresholdWarning)
		for _, sample := range ParseTSV(out, len(keys)) {
			uid := TargetUID(keys, sample.Tags)
			key := fmt.Sprintf("%d|%s", pol.ID, uid)
			seen[key] = struct{}{}
			level := LevelOf(sample.Value, critical, errThr, warn)
			entry, hasEntry := state.Firing[key]
			if level == LevelRecovered {
				if !hasEntry {
					continue
				}
				state.Miss[key]++
				if state.Miss[key] < c.RecoverAfter {
					continue
				}
				delete(state.Miss, key)
				state.Cooldown[key] = now + int64(c.RearmTicks*c.TickSeconds)
				events = append(events, newEvent(pol, keys, sample, LevelRecovered, now, entry.FirstSeen))
				delete(state.Firing, key)
				res.Recovered++
				continue
			}
			if until, ok := state.Cooldown[key]; ok && now < until {
				continue
			}
			delete(state.Miss, key)
			if !hasEntry || entry.Level != level {
				start := now
				if hasEntry {
					start = entry.FirstSeen
				}
				events = append(events, newEvent(pol, keys, sample, level, now, start))
				state.Firing[key] = Entry{PolicyID: pol.ID, Name: pol.Name, Level: level, FirstSeen: start, LastValue: sample.Value}
				res.Firing++
			} else {
				entry.LastValue = sample.Value
				state.Firing[key] = entry
			}
		}
	}
	// Keys that vanished from this tick: recover once the streak is reached.
	keysToRecover := make([]string, 0, len(state.Firing))
	for key := range state.Firing {
		if _, ok := seen[key]; !ok {
			keysToRecover = append(keysToRecover, key)
		}
	}
	sort.Strings(keysToRecover)
	for _, key := range keysToRecover {
		entry := state.Firing[key]
		state.Miss[key]++
		if state.Miss[key] < c.RecoverAfter {
			continue
		}
		delete(state.Miss, key)
		state.Cooldown[key] = now + int64(c.RearmTicks*c.TickSeconds)
		events = append(events, Event{
			PolicyID: entry.PolicyID, Policy: entry.Name, Level: LevelRecovered,
			Value: entry.LastValue, TargetUID: strings.SplitN(key, "|", 2)[1],
			Time: now, EpisodeStart: entry.FirstSeen,
		})
		delete(state.Firing, key)
		res.Recovered++
	}
	// Drop expired cooldowns so the state file does not grow forever.
	for key, until := range state.Cooldown {
		if until < now-int64(3600) {
			delete(state.Cooldown, key)
		}
	}
	res.Events = len(events)
	if c.DryRun || len(events) == 0 {
		if !c.DryRun {
			if err := SaveState(c.StatePath, state); err != nil {
				return res, err
			}
		}
		return res, joinErrs(evalErr)
	}
	seq := int64(0)
	nextID := func() int64 {
		seq++
		return (int64(now) << 32) | (seq & 0x3FFFFF)
	}
	if err := WriteBack(ctx, c, events, nextID); err != nil {
		evalErr = append(evalErr, fmt.Sprintf("write-back: %v", err))
	}
	if n, err := WriteFlowTags(ctx, c, state, events); err != nil {
		evalErr = append(evalErr, fmt.Sprintf("flow_tag: %v", err))
	} else {
		res.FlowTags = n
	}
	pushed, err := Push(ctx, c, events)
	if err != nil {
		evalErr = append(evalErr, fmt.Sprintf("push: %v", err))
	} else {
		res.Pushed = pushed
	}
	if err := SaveState(c.StatePath, state); err != nil {
		return res, err
	}
	return res, joinErrs(evalErr)
}

func newEvent(pol Policy, keys []string, sample Sample, level int, now, start int64) Event {
	return Event{
		PolicyID: pol.ID, Policy: pol.Name, Level: level, Value: sample.Value,
		Keys: keys, TagValues: sample.Tags, TargetUID: TargetUID(keys, sample.Tags),
		Time: now, EpisodeStart: start,
	}
}

func joinErrs(list []string) error {
	if len(list) == 0 {
		return nil
	}
	return fmt.Errorf("%s", strings.Join(list, "; "))
}

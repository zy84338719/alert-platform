package upstreambridge

import (
	"context"
	"fmt"
)

// ensureSentMaps makes the flow_tag bookkeeping maps usable on a fresh state.
func (s *State) ensureSentMaps() {
	if s.SentFields == nil {
		s.SentFields = map[string]bool{}
	}
	if s.SentValues == nil {
		s.SentValues = map[string]bool{}
	}
}

// WriteFlowTags mirrors the vendor's GenerateNewFlowTags: one row per tag in
// <prefix>_custom_field and one per (tag, value) in <prefix>_custom_field_value.
// The native UI reads these for its tag filters. Bookkeeping only advances
// after ClickHouse accepted every row, so a transient failure does not lose
// index entries permanently.
func WriteFlowTags(ctx context.Context, c *Config, s *State, evs []Event) (int, error) {
	if c.FlowTagPrefix == "" || len(evs) == 0 {
		return 0, nil
	}
	s.ensureSentMaps()
	now := c.Now().Unix()
	var newFields []string
	type pair struct{ name, value string }
	var pairs []pair
	var pairKeys []string
	for _, e := range evs {
		for i, k := range e.Keys {
			if i >= len(e.TagValues) {
				continue
			}
			v := e.TagValues[i]
			if !s.SentFields[k] && !containsStr(newFields, k) {
				newFields = append(newFields, k)
			}
			key := k + "|" + v
			if s.SentValues[key] {
				continue
			}
			dup := false
			for _, pr := range pairs {
				if pr.name == k && pr.value == v {
					dup = true
					break
				}
			}
			if !dup {
				pairs = append(pairs, pair{k, v})
				pairKeys = append(pairKeys, key)
			}
		}
	}
	if len(newFields) == 0 && len(pairs) == 0 {
		return 0, nil
	}
	cols := "time," + BT + "table" + BT + ",vpc_id,pod_ns_id,field_type,field_name,field_value_type,team_id"
	var stmts []string
	for _, f := range newFields {
		stmts = append(stmts, fmt.Sprintf("INSERT INTO %s.%s_custom_field (%s) VALUES (%d,'alert_event',0,0,'tag',%s,'string',1)",
			c.FlowTagDatabase, c.FlowTagPrefix, cols, now, quoteString(f)))
	}
	for _, pr := range pairs {
		stmts = append(stmts, fmt.Sprintf("INSERT INTO %s.%s_custom_field_value (%s,field_value,count) VALUES (%d,'alert_event',0,0,'tag',%s,'string',1,%s,1)",
			c.FlowTagDatabase, c.FlowTagPrefix, cols, now, quoteString(pr.name), quoteString(pr.value)))
	}
	for _, st := range stmts {
		if _, err := QueryCH(ctx, c, st); err != nil {
			return 0, err
		}
	}
	for _, f := range newFields {
		s.SentFields[f] = true
	}
	for _, k := range pairKeys {
		s.SentValues[k] = true
	}
	return len(stmts), nil
}

func containsStr(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

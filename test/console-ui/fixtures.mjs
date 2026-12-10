// Fixtures shaped like the real API (envelope {code,data,message}). Kept tiny:
// the tests assert on structure and degradation, not on production volumes.
export const fixtures = {
  "/alerts/v1": {
    alerts: [
      { instance_id: "11111111-1111-1111-1111-111111111111", tenant_id: "t", name: "HighCPU", severity: "SEVERITY_WARNING",
        monitor_state: "firing", labels: { namespace: "monitoring" }, starts_at: { seconds: 1, nanos: 0 },
        last_observed_at: { seconds: 2, nanos: 0 } },
      { instance_id: "22222222-2222-2222-2222-222222222222", tenant_id: "t", name: "DiskFull", severity: "SEVERITY_CRITICAL",
        monitor_state: "firing", labels: { namespace: "(cluster)" }, starts_at: { seconds: 1, nanos: 0 },
        last_observed_at: { seconds: 2, nanos: 0 } },
    ],
    total_estimate: 12,
  },
  "/alerts/v1/page2": {
    alerts: [
      { instance_id: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", tenant_id: "t", name: "OldAlert", severity: "SEVERITY_INFO",
        monitor_state: "stale", labels: { namespace: "default" }, starts_at: { seconds: 1, nanos: 0 },
        last_observed_at: { seconds: 2, nanos: 0 } },
    ],
    total_estimate: 30,
  },
  "/incidents/v1": {
    incidents: [
      { id: "33333333-3333-3333-3333-333333333333", title: "HighCPU", status: "open", version: 3 },
      { id: "44444444-4444-4444-4444-444444444444", title: "DiskFull", status: "open", version: 1 },
    ],
  },
  "/notifications/v1": {
    tasks: Array.from({ length: 200 }, (_, i) => ({
      task_id: "task-" + String(i).padStart(3, "0"),
      created_at: "2026-12-09T0" + (i % 10) + ":" + String(i % 60).padStart(2, "0") + ":00Z",
      notification_type: i % 3 === 0 ? "firing" : "resolved",
      status: i === 0 ? "failed" : "sent",
      attempts: 1,
      receiver_id: i % 2 ? "default" : "oncall",
      message: "[alert-platform] notification " + i,
    })),
  },
  "/edge/v1/status": {
    edges: [
      { source_id: "55555555-5555-5555-5555-555555555555", wal_bytes: 2048, wal_pending: 3, updated_at: "2026-12-09T00:00:00Z" },
    ],
  },
  "/sources/v1": {
    sources: [
      { source_id: "55555555-5555-5555-5555-555555555555", name: "k3s43-prometheus", source_type: 2, enabled: true,
        health_status: "ok", last_seen_at: { seconds: 2, nanos: 0 } },
      { source_id: "66666666-6666-6666-6666-666666666666", name: "k3s43-smoke", source_type: 1, enabled: true,
        health_status: "stale", last_seen_at: { seconds: 2, nanos: 0 } },
      { source_id: "77777777-7777-7777-7777-777777777777", name: "platform-rule-engine", source_type: 4, enabled: true,
        health_status: "unknown", last_seen_at: null },
    ],
  },
  "/channels/v1": {
    channels: [{
      channel_id: "88888888-8888-8888-8888-888888888888",
      name: "notify-sink",
      type: "webhook",
      webhook_url: "https://notify-sink.alert-platform.svc.cluster.local/hook",
      enabled: true,
      is_default: true,
    }],
  },
  "/policies/v1/routes": {
    routes: [{ policy_id: "99999999-9999-9999-9999-999999999999", name: "prod", priority: 10, version: 2,
      matchers: [{ name: "ns", operation: "EQ", value: "prod" }] }],
  },
  "/policies/v1/silences": {
    silences: [{
      silence_id: "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
      matchers: [{ name: "ns", operation: "EQ", value: "prod" }],
      starts_at: { seconds: Math.floor(Date.now() / 1000) - 600, nanos: 0 },
      ends_at: { seconds: Math.floor(Date.now() / 1000) + 3600, nanos: 0 },
      reason: "maintenance",
    }],
  },
  "/policies/v1/rollouts": {
    rollouts: [{
      policy_id: "99999999-9999-9999-9999-999999999999",
      stage: "shadow", clusters: ["prod"], sources: [], percent: 0, version: 2,
      actor: "ops", updated_at: { seconds: Math.floor(Date.now() / 1000), nanos: 0 },
    }],
  },
  "/policies/v1/quality/noise": {
    alerts_firing: 40, incidents: 9, baseline_incidents: 30, incident_reduction_rate: 0.7,
    notifications_total: 120, notifications_suppressed: 30, notification_reduction_rate: 0.25,
  },
  "/policies/v1/quality/daily": {
    days: [
      { day: "2026-12-08", firing_transitions: 40, distinct_fingerprints: 20, repeat_rate: 0.5, incidents_created: 9,
        unacked_rate: 0.1, mtta_seconds: 600, incidents_closed: 8, mttr_seconds: 3600, notifications_total: 120,
        suppress_rate: 0.25, false_positive_rate: 0.05 },
    ],
  },
  "/metrics/v1/query": {
    metric: "ingest_events_rate", unit: "events/s", step_seconds: 60,
    points: [{ timestamp: 1, value: 1.5 }, { timestamp: 61, value: 2.5 }],
  },
  "/audit/v1": { entries: [{ created_at: "2026-12-09T00:00:00Z", actor_id: "ops", operation: "rule.create",
    object_type: "alert_rule", object_id: "aaaaaaaa-1111-2222-3333-444444444444", details: { k: "v" } }] },
  "/version": { version: "test-build" },
};

export const alertDetail = {
  alert: {
    instance_id: "11111111-1111-1111-1111-111111111111", tenant_id: "t", name: "HighCPU",
    severity: "SEVERITY_WARNING", monitor_state: "firing", version: 2,
    fingerprint: "fp-abc123", labels: { namespace: "monitoring" },
    starts_at: { seconds: 1, nanos: 0 }, ends_at: { seconds: 0, nanos: 0 },
  },
};

export const transitions = {
  transitions: [{ transition_at: { seconds: 1, nanos: 0 }, from_state: "pending", to_state: "firing",
    event_id: "evt-1" }],
};

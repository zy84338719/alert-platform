#!/usr/bin/env bash
# P12-001 replay drill: the entity-UID correlation graph must reproduce the
# SAME incident state when the SAME input stream is replayed, and a second
# correlation pass over merged state must be a no-op (deterministic plan).
#
# Flow: dedicated DB -> migrations -> ingest a node alert + a container alert
# on that node (container_hostname label) -> wait for the 30s correlation tick
# -> assert ONE incident holding BOTH alerts with host evidence -> replay the
# exact same batch (receipts dedup) and a second correlation tick -> assert the
# state is unchanged (exactly-once).
#
# Prereq: make dev-deps (compose PG/Kafka). Overrides:
#   ALERT_TEST_PG_DSN, ALERT_TEST_KAFKA_BROKERS, ALERT_PG_CONTAINER
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
RUN_ID="$(date +%s)"
PG_BASE="${ALERT_TEST_PG_DSN:-postgres://postgres:postgres@127.0.0.1:55432/alert_platform?sslmode=disable}"
BROKERS="${ALERT_TEST_KAFKA_BROKERS:-127.0.0.1:19092}"
PGC="${ALERT_PG_CONTAINER:-dev-postgres-1}"
DB="alert_corr_${RUN_ID}"
DSN="${PG_BASE%/*}/${DB}?sslmode=disable"
WORK="$(mktemp -d)"
API_PORT=18860
WORKER_PORT=18861
API_PID=""
WORKER_PID=""

step() { echo "==> $*"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
psql_q() { docker exec "$PGC" psql -U postgres -d "$DB" -qtAc "$1"; }

cleanup() {
  [ -n "$API_PID" ] && kill "$API_PID" 2>/dev/null || true
  [ -n "$WORKER_PID" ] && kill "$WORKER_PID" 2>/dev/null || true
  if [ "${KEEP_WORK:-0}" != "1" ]; then
    docker exec "$PGC" psql -U postgres -qc "DROP DATABASE IF EXISTS ${DB} WITH (FORCE)" >/dev/null 2>&1 || true
    rm -rf "$WORK"
  fi
}
trap cleanup EXIT

step "dedicated database + schema + topic + source"
docker exec "$PGC" psql -U postgres -qc "DROP DATABASE IF EXISTS ${DB} WITH (FORCE)" >/dev/null
docker exec "$PGC" psql -U postgres -qc "CREATE DATABASE ${DB}" >/dev/null
go run ./cmd/alert-migrate -dsn "$DSN" >/dev/null
TOPIC="alert.corr.${RUN_ID}"
docker exec dev-kafka-1 kafka-topics --bootstrap-server localhost:29092 \
  --create --if-not-exists --topic "$TOPIC" --partitions 1 >/dev/null 2>&1 || true
TENANT="cccc0000-0000-0000-0000-0000000000a1"
SOURCE="cccc0000-0000-0000-0000-0000000000a2"
SRC_TOKEN="aps_corr_${RUN_ID}"
SRC_HASH=$(python3 -c "import hashlib;print(hashlib.sha256('$SRC_TOKEN'.encode()).hexdigest())")
docker exec "$PGC" psql -U postgres -d "$DB" -qc "
INSERT INTO alert_sources (tenant_id, source_id, name, source_type, vendor_version, adapter_version, cluster_id, enabled, health_status)
VALUES ('$TENANT','$SOURCE','corr','deepflow','7.2.4','x','c1',true,'unknown');
INSERT INTO source_credentials (tenant_id, source_id, token_hash) VALUES ('$TENANT','$SOURCE','$SRC_HASH');" >/dev/null

step "api + worker (escalation/correlation tick = 30s)"
go build -o "$WORK/api" ./cmd/alert-api
go build -o "$WORK/worker" ./cmd/alert-worker
ALERT_PG_DSN="$DSN" ALERT_KAFKA_BROKERS="$BROKERS" ALERT_API_ADDR=":${API_PORT}" \
  ALERT_KAFKA_TOPIC="$TOPIC" LOG_LEVEL="${DRILL_LOG_LEVEL:-error}" \
  "$WORK/api" > "$WORK/api.log" 2>&1 & API_PID=$!
ALERT_PG_DSN="$DSN" ALERT_KAFKA_BROKERS="$BROKERS" ALERT_KAFKA_TOPIC="$TOPIC" \
  ALERT_KAFKA_GROUP="corr-${RUN_ID}" ALERT_WORKER_ADDR=":${WORKER_PORT}" \
  ALERT_STALE_AFTER=1h LOG_LEVEL="${DRILL_LOG_LEVEL:-error}" \
  "$WORK/worker" > "$WORK/worker.log" 2>&1 & WORKER_PID=$!
for i in $(seq 1 50); do curl -sf "http://127.0.0.1:${API_PORT}/healthz" >/dev/null 2>&1 && break; sleep 0.2; done
curl -sf "http://127.0.0.1:${API_PORT}/healthz" >/dev/null 2>&1 || fail "api did not come up"

BATCH="corr-${RUN_ID}-1"
post_batch() {
  local code
  code=$(curl -s --max-time 5 -o "$WORK/post.out" -w '%{http_code}' \
    -X POST "http://127.0.0.1:${API_PORT}/ingest/v1/events:batch" \
    -H 'Content-Type: application/json' -H "Authorization: Bearer ${SRC_TOKEN}" \
    --data-binary "{\"batch_id\":\"${BATCH}\",\"events\":[
      {\"kind\":1,\"signal\":1,\"severity\":1,\"alert_name\":\"NodeCPU\",\"event_key\":\"corr-node-${RUN_ID}\",
       \"resource\":{\"resource_type\":\"node\",\"resource_uid\":\"host-1\",\"cluster_id\":\"c1\"},
       \"source\":{\"source_id\":\"$SOURCE\",\"external_rule_id\":\"rule-node\"},
       \"labels\":{\"ns\":\"demo\"}},
      {\"kind\":1,\"signal\":1,\"severity\":1,\"alert_name\":\"ContainerThrottled\",\"event_key\":\"corr-ctr-${RUN_ID}\",
       \"resource\":{\"resource_type\":\"container\",\"resource_uid\":\"cid-1\",\"cluster_id\":\"c1\"},
       \"source\":{\"source_id\":\"$SOURCE\",\"external_rule_id\":\"rule-ctr\"},
       \"labels\":{\"container_hostname\":\"host-1\"}}]}")
  [ "$code" = "202" ] || { cat "$WORK/post.out"; fail "ingest returned $code, want 202"; }
}

step "round 1: ingest node + container alerts, wait for the correlation tick"
post_batch
deadline=$(( $(date +%s) + 90 ))
while [ "$(date +%s)" -lt "$deadline" ]; do
  auto=$(psql_q "SELECT count(*) FROM incident_alerts WHERE relation_type='auto_correlated'")
  [ "$auto" = "1" ] && break
  sleep 1
done
[ "$auto" = "1" ] || fail "no auto_correlated link within 90s (correlation tick missed)"

incidents=$(psql_q "SELECT count(DISTINCT ia.incident_id) FROM incident_alerts ia
  JOIN alert_instances i ON i.id=ia.alert_instance_id
  WHERE i.entity_uid IN ('host-1','cid-1')")
[ "$incidents" = "1" ] || fail "distinct incidents=$incidents, want 1"
# P12-003: the merge must persist a decision row with graph evidence.
decisions=$(psql_q "SELECT count(*) FROM correlation_decisions WHERE decision='merged'")
[ "$decisions" = "1" ] || fail "correlation_decisions merged rows=$decisions, want 1"
dec_evidence=$(psql_q "SELECT evidence::text FROM correlation_decisions WHERE decision='merged' LIMIT 1")
echo "$dec_evidence" | grep -q "host:host-1" || fail "decision evidence missing host token: $dec_evidence"
dec_rule=$(psql_q "SELECT rule_version FROM correlation_decisions WHERE decision='merged' LIMIT 1")
[ "$dec_rule" = "p12-001/v1" ] || fail "decision rule_version=$dec_rule, want p12-001/v1"
evidence=$(psql_q "SELECT details::text FROM audit_logs WHERE operation='incident.auto_correlate' ORDER BY created_at DESC LIMIT 1")
echo "    round 1: incidents=$incidents auto_links=1"
echo "    evidence: $evidence"
echo "$evidence" | grep -q "host:host-1" || fail "evidence missing host token"
echo "$evidence" | grep -q "time_window" || fail "evidence missing time_window"

step "round 2 (replay): same batch again -> receipts dedup, state unchanged"
post_batch
sleep 3
auto2=$(psql_q "SELECT count(*) FROM incident_alerts WHERE relation_type='auto_correlated'")
incidents2=$(psql_q "SELECT count(DISTINCT ia.incident_id) FROM incident_alerts ia
  JOIN alert_instances i ON i.id=ia.alert_instance_id
  WHERE i.entity_uid IN ('host-1','cid-1')")
receipts=$(psql_q "SELECT count(*) FROM event_receipts")
[ "$auto2" = "1" ] || fail "replay duplicated merges: auto_links=$auto2"
[ "$incidents2" = "1" ] || fail "replay changed incident topology: incidents=$incidents2"
[ "$receipts" = "2" ] || fail "replay created new receipts: $receipts (want 2)"
echo "    round 2: incidents=$incidents2 auto_links=$auto2 receipts=$receipts (unchanged)"

step "round 3: a second correlation pass over merged state is a no-op"
sleep 35   # one more 30s tick
auto3=$(psql_q "SELECT count(*) FROM incident_alerts WHERE relation_type='auto_correlated'")
incidents3=$(psql_q "SELECT count(DISTINCT ia.incident_id) FROM incident_alerts ia
  JOIN alert_instances i ON i.id=ia.alert_instance_id
  WHERE i.entity_uid IN ('host-1','cid-1')")
[ "$auto3" = "1" ] || fail "second pass duplicated merges: auto_links=$auto3"
[ "$incidents3" = "1" ] || fail "second pass changed topology: incidents=$incidents3"
echo "    round 3: incidents=$incidents3 auto_links=$auto3 (no-op)"

echo "CORRELATION REPLAY DRILL PASS: 同输入重放与二次扫描均恰一次（节点+容器主机共现聚成单一 incident，证据可审计）"
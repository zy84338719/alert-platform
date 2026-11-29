#!/usr/bin/env bash
# EDGE-001 / P11 清单 #6「Edge 弱网补传」本地复刻（≈弱网 = 中央 api 不可达）。
# 场景：edge 持续收 vendor 推送，中央 api 中途宕机。断言：
#   1) 中央不可达期间 edge 本地 WAL 吸收：vendor 推送全部 202（fsync-before-ack，
#      EDGE-001）、WAL 待确认记录增长、edge 自身存活；
#   2) 恢复后 WAL 自动排空，中心侧恰好一次收敛（receipts == 总推送数、零重复迁移）。
# 真实弱网（tc netem 丢包/限速 30min）需容器网络控制面，在 perf 集群执行
#（docs/12《P11 正式容量矩阵跑批清单》#6）。与任何 Kafka 负载错峰执行。
set -euo pipefail
cd "$(dirname "$0")/.."

BROKERS="${ALERT_TEST_KAFKA_BROKERS:-127.0.0.1:19092}"
RUN_ID="$(date +%s)"
WORK=".dev/edge-wal-${RUN_ID}"
DB="alert_ewal_${RUN_ID}"
PGC="${ALERT_PG_CONTAINER:-dev-postgres-1}"
mkdir -p "$WORK/wal"

cleanup() {
  [ -n "${EDGE_PID:-}" ] && kill "$EDGE_PID" 2>/dev/null || true
  [ -n "${WORKER_PID:-}" ] && kill "$WORKER_PID" 2>/dev/null || true
  [ -n "${API_PID:-}" ] && kill "$API_PID" 2>/dev/null || true
  if [ "${KEEP_WORK:-0}" = "1" ]; then echo "logs kept: $WORK"; else
    rm -rf "$WORK"
    docker exec "$PGC" psql -U postgres -qc "DROP DATABASE IF EXISTS ${DB} WITH (FORCE)" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

step() { echo "==> $*"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
psql_q() { docker exec "$PGC" psql -U postgres -d "$DB" -qtAc "$1"; }
DSN="postgres://postgres:postgres@127.0.0.1:55432/${DB}?sslmode=disable"

step "dedicated database + schema + topic"
docker exec "$PGC" psql -U postgres -qc "DROP DATABASE IF EXISTS ${DB} WITH (FORCE)" >/dev/null
docker exec "$PGC" psql -U postgres -qc "CREATE DATABASE ${DB}" >/dev/null
go run ./cmd/alert-migrate -dsn "$DSN" >/dev/null
TOPIC="alert.ewal.${RUN_ID}"
docker exec dev-kafka-1 kafka-topics --bootstrap-server localhost:29092 --create --topic "$TOPIC" --partitions 1 >/dev/null 2>&1 || true

step "seed identities: vendor source + edge uplink credential (P8 X-Edge-Id)"
TENANT="eeee0000-0000-0000-0000-0000000000f1"
SOURCE="eeee0000-0000-0000-0000-0000000000f2"
VENDOR_TOKEN="aps_ewal_vendor_${RUN_ID}"
VENDOR_HASH=$(python3 -c "import hashlib;print(hashlib.sha256('$VENDOR_TOKEN'.encode()).hexdigest())")
EDGE_ID="edge-ewal-${RUN_ID}"
UPLINK_TOKEN="aps_ewal_uplink_${RUN_ID}"
UPLINK_HASH=$(python3 -c "import hashlib;print(hashlib.sha256('$UPLINK_TOKEN'.encode()).hexdigest())")
docker exec "$PGC" psql -U postgres -d "$DB" -qc "
INSERT INTO alert_sources (tenant_id, source_id, name, source_type, vendor_version, adapter_version, cluster_id, enabled, health_status)
VALUES ('$TENANT','$SOURCE','ewal-vendor','deepflow','7.2.4','v1','c1',true,'unknown');
INSERT INTO source_credentials (tenant_id, source_id, token_hash) VALUES ('$TENANT','$SOURCE','$VENDOR_HASH');
INSERT INTO edge_uplink_credentials (edge_id, tenant_id, token_hash, allowed_source_ids)
VALUES ('$EDGE_ID','$TENANT','$UPLINK_HASH',ARRAY['$SOURCE']::UUID[]);" >/dev/null

# edge-sources.json: the edge's LOCAL vendor registry (keyed by token hash).
cat > "$WORK/edge-sources.json" << JSON
{"sources":[{"token_hash":"$VENDOR_HASH","tenant_id":"$TENANT","source_id":"$SOURCE","cluster_id":"c1","type":"deepflow"}]}
JSON

step "build + start central api/worker + edge (WAL dir $WORK/wal)"
go build -o "$WORK/api" ./cmd/alert-api
go build -o "$WORK/worker" ./cmd/alert-worker
go build -o "$WORK/edge" ./cmd/alert-edge
ALERT_PG_DSN="$DSN" ALERT_KAFKA_BROKERS="$BROKERS" ALERT_API_ADDR=":18700" ALERT_KAFKA_TOPIC="$TOPIC" \
  LOG_LEVEL="${DRILL_LOG_LEVEL:-error}" "$WORK/api" > "$WORK/api.log" 2>&1 & API_PID=$!
ALERT_PG_DSN="$DSN" ALERT_KAFKA_BROKERS="$BROKERS" ALERT_KAFKA_TOPIC="$TOPIC" \
  ALERT_KAFKA_GROUP="ewal-${RUN_ID}" ALERT_WORKER_ADDR=":18701" ALERT_STALE_AFTER=1h \
  LOG_LEVEL="${DRILL_LOG_LEVEL:-error}" "$WORK/worker" > "$WORK/worker.log" 2>&1 & WORKER_PID=$!
ALERT_API_ORIGIN="http://127.0.0.1:18700" ALERT_EDGE_ADDR=":18702" \
  ALERT_EDGE_WAL_DIR="$WORK/wal" ALERT_EDGE_SOURCES_FILE="$WORK/edge-sources.json" \
  ALERT_EDGE_UPLINK_TOKEN="$UPLINK_TOKEN" ALERT_EDGE_ID="$EDGE_ID" \
  ALERT_HEARTBEAT_SOURCE_ID="$SOURCE" LOG_LEVEL="${DRILL_LOG_LEVEL:-error}" \
  "$WORK/edge" > "$WORK/edge.log" 2>&1 & EDGE_PID=$!
for i in $(seq 1 50); do curl -sf http://127.0.0.1:18700/healthz >/dev/null 2>&1 && break; sleep 0.2; done
curl -sf http://127.0.0.1:18700/healthz >/dev/null 2>&1 || fail "central api did not come up"
curl -sf http://127.0.0.1:18702/healthz >/dev/null 2>&1 || fail "edge did not come up"

# feed <n> — one DeepFlow bridge event through the edge's LOCAL vendor endpoint.
feed() {
  local n="$1" now
  now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  curl -s --max-time 5 -o /dev/null -w '%{http_code}' -X POST \
    "http://127.0.0.1:18702/ingest/external/deepflow/v7_2/events" \
    -H "Authorization: Bearer ${VENDOR_TOKEN}" -H 'Content-Type: application/json' \
    --data-binary "{\"schema_version\":\"deepflow.bridge.v1\",\"source_id\":\"$SOURCE\",\"external_event_id\":\"ewal-${RUN_ID}-$n\",\"policy_id\":\"p-ewal\",\"event_level\":\"critical\",\"alert_name\":\"EdgeWAL $n\",\"target_key\":\"pod/$n\",\"occurred_at\":\"$now\",\"cluster_id\":\"c1\",\"entity_type\":\"pod\"}"
}

# edge_pending reads the envelope-wrapped stats (the middleware stack wraps
# handler maps as {code,data,message,trace_id}; /healthz is exempt via
# probePaths but /edge/stats is NOT). No silent fallback: a parse failure must
# fail the drill loudly, not read as "0 pending".
edge_pending() {
  curl -s --max-time 5 http://127.0.0.1:18702/edge/stats \
    | python3 -c "import json,sys; print(json.load(sys.stdin)['data']['wal_pending'])"
}

step "phase A: baseline 5 batches land end-to-end"
for i in $(seq 1 5); do
  code=$(feed "base-$i")
  [ "$code" = "202" ] || fail "edge vendor push base-$i got HTTP $code (want 202)"
done
for i in $(seq 1 120); do
  R=$(psql_q "SELECT count(*) FROM event_receipts" 2>/dev/null || echo 0)
  [ "$R" -ge 5 ] && break
  sleep 0.5
done
[ "$(psql_q 'SELECT count(*) FROM event_receipts')" -ge 5 ] || fail "baseline batches did not reach the center"

step "phase B: central api DOWN — edge WAL must absorb everything"
kill "$API_PID" 2>/dev/null
wait "$API_PID" 2>/dev/null || true
API_PID=""
sleep 1
curl -sf --max-time 2 http://127.0.0.1:18700/healthz >/dev/null 2>&1 && fail "central api still alive after kill"

ACCEPTED=0
for i in $(seq 1 10); do
  code=$(feed "down-$i")
  [ "$code" = "202" ] || fail "edge vendor push down-$i got HTTP $code while central down (want 202: WAL is the durable buffer, EDGE-001 fsync-before-ack)"
  ACCEPTED=$((ACCEPTED+1))
done
echo "    accepted while central down: ${ACCEPTED}/10"
curl -sf --max-time 5 http://127.0.0.1:18702/healthz >/dev/null 2>&1 || fail "edge died while central was down"
PEND=$(edge_pending) || fail "cannot read /edge/stats"
[ "$PEND" -ge 1 ] || fail "wal_pending=$PEND after 10 unacknowledged pushes (WAL must hold them); raw stats: $(curl -s http://127.0.0.1:18702/edge/stats)"
echo "    wal_pending=${PEND} (records awaiting center ack)"

step "phase C: recovery — WAL drains, exactly-once convergence"
ALERT_PG_DSN="$DSN" ALERT_KAFKA_BROKERS="$BROKERS" ALERT_API_ADDR=":18700" ALERT_KAFKA_TOPIC="$TOPIC" \
  LOG_LEVEL="${DRILL_LOG_LEVEL:-error}" "$WORK/api" > "$WORK/api-recover.log" 2>&1 & API_PID=$!
for i in $(seq 1 50); do curl -sf http://127.0.0.1:18700/healthz >/dev/null 2>&1 && break; sleep 0.2; done
curl -sf http://127.0.0.1:18700/healthz >/dev/null 2>&1 || fail "central api did not restart"
for i in $(seq 1 120); do
  PEND=$(edge_pending)
  R=$(psql_q "SELECT count(*) FROM event_receipts" 2>/dev/null || echo 0)
  [ "$PEND" = "0" ] && [ "$R" -ge 15 ] && break
  sleep 1
done
[ "$(edge_pending)" = "0" ] || fail "WAL did not drain after recovery (wal_pending=$(edge_pending))"
R=$(psql_q "SELECT count(*) FROM event_receipts")
[ "$R" = "15" ] || fail "receipts=$R want exactly 15 (5 baseline + 10 outage; no loss, no double-apply)"
TR=$(psql_q "SELECT count(*) FROM alert_transitions")
[ "$TR" -le "$R" ] || fail "transitions=$TR > receipts=$R (duplicate effects)"
DUP=$(psql_q "SELECT count(*) FROM (SELECT transition_id FROM alert_transitions GROUP BY transition_id HAVING count(*)>1) x")
[ "$DUP" = "0" ] || fail "duplicate transition ids after WAL replay"
echo "    wal_pending=0 receipts=$R transitions=$TR"
echo "EDGE WAL BACKUP DRILL PASS: 中央宕机期 WAL 全吸收（10/10 durable 202）、恢复后排空、恰一次收敛零重复"

#!/usr/bin/env bash
# P11 / issue #9 "Kafka 故障注入" drill（PG 侧已由 drill_t010.sh 覆盖）。
# 场景：Kafka broker 在持续推送/消费中途宕机。断言：
#   1) 故障期间 ingest 拒绝（绝不静默 202 丢事件），/readyz 转红（Kafka metadata 检查）；
#   2) worker 消费 fail-stop（不提交 offset），api 保持存活（/livez）；
#   3) 恢复后全部收敛：202 过的事件恰好落库一次，零重复迁移。
# 注意：使用共享 compose Kafka（dev-kafka-1）——不要与其他 Kafka 负载（perf_matrix）并跑。
set -euo pipefail
cd "$(dirname "$0")/.."

BROKERS="${ALERT_TEST_KAFKA_BROKERS:-127.0.0.1:19092}"
RUN_ID="$(date +%s)"
WORK=".dev/kafka-outage-${RUN_ID}"
DB="alert_kout_${RUN_ID}"
PGC="${ALERT_PG_CONTAINER:-dev-postgres-1}"
KCONT="${ALERT_KAFKA_CONTAINER:-dev-kafka-1}"
mkdir -p "$WORK"

cleanup() {
  docker start "$KCONT" >/dev/null 2>&1 || true   # the drill stopped it; always bring it back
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
TOPIC="alert.kout.${RUN_ID}"
docker exec "$KCONT" kafka-topics --bootstrap-server localhost:29092 --create --topic "$TOPIC" --partitions 1 >/dev/null 2>&1 || true

step "seed source + credentials (P7-P0-03: ingest is credential-gated)"
TENANT="ffff0000-0000-0000-0000-0000000000e1"
SOURCE="ffff0000-0000-0000-0000-0000000000e2"
SRC_TOKEN="aps_kout_${RUN_ID}"
SRC_HASH=$(python3 -c "import hashlib;print(hashlib.sha256('$SRC_TOKEN'.encode()).hexdigest())")
docker exec "$PGC" psql -U postgres -d "$DB" -qc "
INSERT INTO alert_sources (tenant_id, source_id, name, source_type, vendor_version, adapter_version, cluster_id, enabled, health_status)
VALUES ('$TENANT','$SOURCE','kafka-outage','deepflow','7.2.4','x','c1',true,'unknown');
INSERT INTO source_credentials (tenant_id, source_id, token_hash) VALUES ('$TENANT','$SOURCE','$SRC_HASH');" >/dev/null

step "api + worker (Kafka readiness default ON)"
go build -o "$WORK/api" ./cmd/alert-api
go build -o "$WORK/worker" ./cmd/alert-worker
ALERT_PG_DSN="$DSN" ALERT_KAFKA_BROKERS="$BROKERS" ALERT_API_ADDR=":18600" ALERT_KAFKA_TOPIC="$TOPIC" LOG_LEVEL="${DRILL_LOG_LEVEL:-error}" "$WORK/api" > "$WORK/api.log" 2>&1 & API_PID=$!
ALERT_PG_DSN="$DSN" ALERT_KAFKA_BROKERS="$BROKERS" ALERT_KAFKA_TOPIC="$TOPIC" \
  ALERT_KAFKA_GROUP="kout-${RUN_ID}" ALERT_WORKER_ADDR=":18601" ALERT_STALE_AFTER=1h LOG_LEVEL="${DRILL_LOG_LEVEL:-error}" \
  "$WORK/worker" > "$WORK/worker.log" 2>&1 & WORKER_PID=$!
for i in $(seq 1 50); do curl -sf http://127.0.0.1:18600/healthz >/dev/null 2>&1 && break; sleep 0.2; done

# push_once <event_key> — ONE attempt, echoes the HTTP code (no retry: the
# outage window must prove rejection, not hide it behind client retries).
push_once() {
  curl -s --max-time 5 -o /dev/null -w '%{http_code}' -X POST "http://127.0.0.1:18600/ingest/v1/events:batch" \
    -H 'Content-Type: application/json' -H "Authorization: Bearer ${SRC_TOKEN}" \
    --data-binary "{\"batch_id\":\"kout-${RUN_ID}-$1\",\"events\":[{\"kind\":1,\"signal\":1,\"severity\":1,\"alert_name\":\"KOUT $1\",\"event_key\":\"$1\",\"resource\":{\"resource_type\":\"pod\",\"resource_uid\":\"$1\",\"cluster_id\":\"c1\"},\"source\":{\"source_id\":\"$SOURCE\",\"external_rule_id\":\"rule-$1\"}}]}" || echo 000
}

step "baseline: 10 events land"
for i in $(seq 1 10); do
  code=$(push_once "base-$i")
  [ "$code" = "202" ] || fail "baseline push base-$i got HTTP $code (want 202)"
done
for i in $(seq 1 60); do
  R=$(psql_q "SELECT count(*) FROM event_receipts" 2>/dev/null || echo 0)
  [ "$R" -ge 10 ] && break
  sleep 0.5
done
[ "$(psql_q 'SELECT count(*) FROM event_receipts')" -ge 10 ] || fail "baseline events did not land"

step "Kafka OUTAGE mid-stream: stop the broker"
docker stop "$KCONT" >/dev/null
sleep 1

# 1) ingest rejects — a 2xx here would mean silent loss behind the API.
REJECTED=0
for i in $(seq 1 5); do
  code=$(push_once "down-$i")
  [ "$code" = "202" ] && fail "push down-$i got 202 while Kafka was down (silent-loss risk: the event was not durably produced)"
  REJECTED=$((REJECTED+1))
done
echo "    rejected pushes during outage: ${REJECTED}/5 (all non-202, as required)"

# 2) readiness turns red (ALERT_KAFKA_READINESS default true: ingest needs the broker).
rc=$(curl -s --max-time 5 -o /dev/null -w '%{http_code}' http://127.0.0.1:18600/readyz || echo 000)
[ "$rc" = "503" ] || fail "/readyz = $rc while Kafka down (want 503 — metadata check must fail closed)"

# 3) worker fail-stops (consumer fetch error → supervised task exits, offset uncommitted).
# Bounded wait: a worker that REFUSES to exit is a drill failure, not a hang.
WRC=0
exited=0
for i in $(seq 1 30); do
  if ! kill -0 "$WORKER_PID" 2>/dev/null; then exited=1; break; fi
  sleep 1
done
[ "$exited" = 1 ] || { kill "$WORKER_PID" 2>/dev/null || true; fail "worker still running 30s after Kafka stopped (must fail-stop)"; }
wait "$WORKER_PID" 2>/dev/null || WRC=$?
[ "$WRC" -ne 0 ] || fail "worker did not fail-stop while Kafka was down"
WORKER_PID=""
echo "    worker fail-stopped (exit=$WRC)"

# 4) api survives on its own dependencies (PG is up).
kill -0 "$API_PID" 2>/dev/null || fail "api died on Kafka outage (it must survive on PG and serve /livez)"
rc=$(curl -s --max-time 5 -o /dev/null -w '%{http_code}' http://127.0.0.1:18600/livez || echo 000)
[ "$rc" = "200" ] || fail "/livez = $rc while Kafka down (want 200 — process alive)"

step "recovery: broker back; worker restarts; everything converges"
docker start "$KCONT" >/dev/null
for i in $(seq 1 60); do
  docker exec "$KCONT" kafka-broker-api-versions --bootstrap-server localhost:29092 >/dev/null 2>&1 && break
  sleep 1
done
docker exec "$KCONT" kafka-broker-api-versions --bootstrap-server localhost:29092 >/dev/null 2>&1 || fail "kafka did not recover"
ALERT_PG_DSN="$DSN" ALERT_KAFKA_BROKERS="$BROKERS" ALERT_KAFKA_TOPIC="$TOPIC" \
  ALERT_KAFKA_GROUP="kout-${RUN_ID}" ALERT_WORKER_ADDR=":18601" ALERT_STALE_AFTER=1h LOG_LEVEL="${DRILL_LOG_LEVEL:-error}" \
  "$WORK/worker" > "$WORK/worker-recover.log" 2>&1 & WORKER_PID=$!
for i in $(seq 1 10); do
  code=$(push_once "rec-$i")
  [ "$code" = "202" ] || fail "post-recovery push rec-$i got HTTP $code (want 202)"
done
for i in $(seq 1 120); do
  R=$(psql_q "SELECT count(*) FROM event_receipts" 2>/dev/null || echo 0)
  [ "$R" -ge 20 ] && break
  sleep 0.5
done

R=$(psql_q "SELECT count(*) FROM event_receipts")
[ "$R" = "20" ] || fail "receipts=$R want exactly 20 (10 baseline + 10 post-recovery; outage pushes were rejected, never landed)"
TR=$(psql_q "SELECT count(*) FROM alert_transitions")
[ "$TR" -le "$R" ] || fail "transitions=$TR > receipts=$R (duplicate effects)"
sleep 2
DUP=$(psql_q "SELECT count(*) FROM (SELECT transition_id FROM alert_transitions GROUP BY transition_id HAVING count(*)>1) x")
[ "$DUP" = "0" ] || fail "duplicate transition ids after recovery"
rc=$(curl -s --max-time 5 -o /dev/null -w '%{http_code}' http://127.0.0.1:18600/readyz || echo 000)
[ "$rc" = "200" ] || fail "/readyz = $rc after recovery (want 200)"
echo "    receipts=$R transitions=$TR"
echo "KAFKA OUTAGE DRILL PASS: 故障期零静默 202、readyz fail-closed、worker fail-stop、恢复后恰一次收敛零重复"

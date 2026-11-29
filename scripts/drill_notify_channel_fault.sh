#!/usr/bin/env bash
# NOTI-002 本地近似 / P11 清单 #5「通知渠道故障」drill（渠道级真实 HTTP）。
# 场景：默认 webhook 渠道持续返回 500。断言：
#   1) 投递真实发生（故障接收端收到恰好 max_attempts 次 POST）；
#   2) 有界重试后任务进入终态死信（status='failed'，notification_attempts 留全审计），
#      不会无限重试打爆渠道；
#   3) 渠道故障不 crash notifier 关键任务（worker 存活）。
# 飞书/钉钉真实错误码面（限流码/永久码矩阵）需 NOTI-002 沙箱；本地语义覆盖见
# TestNotifyTerminalStates / vendorCheck 单测。
set -euo pipefail
cd "$(dirname "$0")/.."

BROKERS="${ALERT_TEST_KAFKA_BROKERS:-127.0.0.1:19092}"
RUN_ID="$(date +%s)"
WORK=".dev/notify-fault-${RUN_ID}"
DB="alert_nfault_${RUN_ID}"
PGC="${ALERT_PG_CONTAINER:-dev-postgres-1}"
HOOK_PORT=18899
mkdir -p "$WORK"

cleanup() {
  [ -n "${HOOK_PID:-}" ] && kill "$HOOK_PID" 2>/dev/null || true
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
MAX_ATTEMPTS=2

step "failing webhook receiver on :${HOOK_PORT} (500 to everything, counts POSTs)"
cat > "$WORK/failhook.py" << 'PY'
import http.server, sys
counter_path = sys.argv[2]
class H(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        try:
            n = int(open(counter_path).read())
        except Exception:
            n = 0
        n += 1
        open(counter_path, "w").write(str(n))
        self.send_response(500)
        self.end_headers()
        self.wfile.write(b'{"error":"drill: channel is down"}')
    def log_message(self, *a):
        pass
http.server.HTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
PY
echo 0 > "$WORK/hook.count"
python3 "$WORK/failhook.py" "$HOOK_PORT" "$WORK/hook.count" > /dev/null 2>&1 & HOOK_PID=$!
for i in $(seq 1 20); do
  code=$(curl -s --max-time 2 -o /dev/null -w '%{http_code}' -X POST "http://127.0.0.1:${HOOK_PORT}/hook" -d '{}' || echo 000)
  [ "$code" = "500" ] && break
  sleep 0.2
done
[ "$(cat "$WORK/hook.count")" -ge 1 ] || fail "failing receiver not reachable"
echo 0 > "$WORK/hook.count"   # the readiness probe above was not a delivery

step "dedicated database + schema + topic + source"
docker exec "$PGC" psql -U postgres -qc "DROP DATABASE IF EXISTS ${DB} WITH (FORCE)" >/dev/null
docker exec "$PGC" psql -U postgres -qc "CREATE DATABASE ${DB}" >/dev/null
go run ./cmd/alert-migrate -dsn "$DSN" >/dev/null
TOPIC="alert.nfault.${RUN_ID}"
docker exec dev-kafka-1 kafka-topics --bootstrap-server localhost:29092 --create --topic "$TOPIC" --partitions 1 >/dev/null 2>&1 || true
TENANT="dddd0000-0000-0000-0000-0000000000b1"
SOURCE="dddd0000-0000-0000-0000-0000000000b2"
SRC_TOKEN="aps_nfault_${RUN_ID}"
SRC_HASH=$(python3 -c "import hashlib;print(hashlib.sha256('$SRC_TOKEN'.encode()).hexdigest())")
docker exec "$PGC" psql -U postgres -d "$DB" -qc "
INSERT INTO alert_sources (tenant_id, source_id, name, source_type, vendor_version, adapter_version, cluster_id, enabled, health_status)
VALUES ('$TENANT','$SOURCE','nfault','deepflow','7.2.4','x','c1',true,'unknown');
INSERT INTO source_credentials (tenant_id, source_id, token_hash) VALUES ('$TENANT','$SOURCE','$SRC_HASH');
INSERT INTO notification_channels (id, tenant_id, name, type, config, is_default)
VALUES ('abab0000-0000-0000-0000-0000000000f9','$TENANT','faulty-webhook','webhook',
        '{\"webhook_url\":\"http://127.0.0.1:${HOOK_PORT}/hook\"}', true);" >/dev/null

step "api + worker (NOTIFY_MAX_ATTEMPTS=${MAX_ATTEMPTS}, private endpoints allowed for the local receiver)"
go build -o "$WORK/api" ./cmd/alert-api
go build -o "$WORK/worker" ./cmd/alert-worker
ALERT_PG_DSN="$DSN" ALERT_KAFKA_BROKERS="$BROKERS" ALERT_API_ADDR=":18800" ALERT_KAFKA_TOPIC="$TOPIC" \
  LOG_LEVEL="${DRILL_LOG_LEVEL:-error}" "$WORK/api" > "$WORK/api.log" 2>&1 & API_PID=$!
ALERT_PG_DSN="$DSN" ALERT_KAFKA_BROKERS="$BROKERS" ALERT_KAFKA_TOPIC="$TOPIC" \
  ALERT_KAFKA_GROUP="nfault-${RUN_ID}" ALERT_WORKER_ADDR=":18801" ALERT_STALE_AFTER=1h \
  ALERT_NOTIFY_MAX_ATTEMPTS="$MAX_ATTEMPTS" ALERT_ALLOW_PRIVATE_CHANNELS=true \
  LOG_LEVEL="${DRILL_LOG_LEVEL:-error}" "$WORK/worker" > "$WORK/worker.log" 2>&1 & WORKER_PID=$!
for i in $(seq 1 50); do curl -sf http://127.0.0.1:18800/healthz >/dev/null 2>&1 && break; sleep 0.2; done
curl -sf http://127.0.0.1:18800/healthz >/dev/null 2>&1 || fail "api did not come up"

step "fire one alert -> default channel -> delivery hits the failing receiver"
code=$(curl -s --max-time 5 -o /dev/null -w '%{http_code}' -X POST "http://127.0.0.1:18800/ingest/v1/events:batch" \
  -H 'Content-Type: application/json' -H "Authorization: Bearer ${SRC_TOKEN}" \
  --data-binary "{\"batch_id\":\"nfault-${RUN_ID}-1\",\"events\":[{\"kind\":1,\"signal\":1,\"severity\":1,\"alert_name\":\"NotifyFault\",\"event_key\":\"nfault-1\",\"resource\":{\"resource_type\":\"pod\",\"resource_uid\":\"pod-nfault\",\"cluster_id\":\"c1\"},\"source\":{\"source_id\":\"$SOURCE\",\"external_rule_id\":\"rule-nfault\"}}]}")
[ "$code" = "202" ] || fail "push got HTTP $code (want 202)"

step "wait for the dead-letter terminal state (bounded retries, then failed)"
deadline=$(( $(date +%s) + 90 ))
status=""
while [ "$(date +%s)" -lt "$deadline" ]; do
  status=$(psql_q "SELECT status FROM notification_outbox LIMIT 1" 2>/dev/null || echo "")
  [ "$status" = "failed" ] && break
  sleep 1
done
[ "$status" = "failed" ] || fail "task status='$status' want failed (dead letter after ${MAX_ATTEMPTS} attempts); row=$(psql_q 'SELECT id,status,attempts FROM notification_outbox' 2>/dev/null)"

hits=$(cat "$WORK/hook.count")
rows=$(psql_q "SELECT count(*) FROM notification_attempts")
[ "$hits" -ge 2 ] || fail "receiver got $hits POSTs, want >=2 (deliveries must really happen)"
[ "$rows" -ge 2 ] || fail "notification_attempts rows=$rows, want >=2 (audit trail per attempt)"
[ "$rows" -le "$MAX_ATTEMPTS" ] || fail "notification_attempts rows=$rows > max_attempts=$MAX_ATTEMPTS (retries must be bounded)"
kill -0 "$WORKER_PID" 2>/dev/null || fail "worker died on channel failures (notifier must survive delivery failures)"
echo "    receiver POSTs=${hits} attempts rows=${rows} status=failed"
echo "NOTIFY CHANNEL FAULT DRILL PASS: 真实投递 ${hits} 次、有界重试后死信终态、审计完整、worker 存活"

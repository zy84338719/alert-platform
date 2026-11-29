#!/usr/bin/env bash
# NOTI-002 渠道错误码矩阵 drill（P11 清单 #5 欠账：飞书/钉钉错误码矩阵本地闭环）。
# mock 沙箱按路径回放厂商真实响应形状，走**真实 worker 投递链路**
# （claim→HTTP→vendorCheck→FinishNotifyTask 终态），断言分流正确：
#   - 成功码        → sent，1 次尝试
#   - 限流码（飞书 9499/99991400、钉钉 130101）→ retryable：第 2 次尝试成功 → sent，2 次尝试
#   - 永久码（飞书 19001、钉钉 310000）/ HTTP 4xx → 立即终态 failed，1 次尝试（不空烧重试）
#   - HTTP 5xx / 429+Retry-After / 2xx 空体（unverified）→ retryable：翻转后第 2 次成功
# 真实飞书/钉钉沙箱联调仍是 NOTI-002 外部项；本 drill 钉住分类矩阵语义。
set -euo pipefail
cd "$(dirname "$0")/.."

BROKERS="${ALERT_TEST_KAFKA_BROKERS:-127.0.0.1:19092}"
RUN_ID="$(date +%s)"
WORK=".dev/channel-matrix-${RUN_ID}"
DB="alert_cmatrix_${RUN_ID}"
PGC="${ALERT_PG_CONTAINER:-dev-postgres-1}"
MOCK_PORT=18877
mkdir -p "$WORK"

cleanup() {
  [ -n "${MOCK_PID:-}" ] && kill "$MOCK_PID" 2>/dev/null || true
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

step "mock vendor sandbox on :${MOCK_PORT} (per-path canned vendor responses, flip lists)"
cat > "$WORK/behaviors.json" << 'JSON'
{
  "/ok_f":    [[200, "{\"code\":0,\"msg\":\"success\"}"]],
  "/ok_d":    [[200, "{\"errcode\":0,\"errmsg\":\"ok\"}"]],
  "/rl_f":    [[200, "{\"code\":9499,\"msg\":\"too many request\"}"], [200, "{\"code\":0,\"msg\":\"success\"}"]],
  "/rl_f2":   [[200, "{\"code\":99991400,\"msg\":\"frequency limit\"}"], [200, "{\"code\":0,\"msg\":\"success\"}"]],
  "/rl_d":    [[200, "{\"errcode\":130101,\"errmsg\":\"send too fast\"}"], [200, "{\"errcode\":0,\"errmsg\":\"ok\"}"]],
  "/perm_f":  [[200, "{\"code\":19001,\"msg\":\"bad request\"}"]],
  "/perm_d":  [[200, "{\"errcode\":310000,\"errmsg\":\"sign not match\"}"]],
  "/h404":    [[404, "nope"]],
  "/h5xx":    [[500, "boom"], [200, "{}"]],
  "/h429":    [[429, "slow down", {"Retry-After": "2"}], [200, "{}"]],
  "/empty":   [[200, ""], [200, "{\"code\":0,\"msg\":\"success\"}"]]
}
JSON
cat > "$WORK/mock.py" << 'PY'
import http.server, json, sys
from urllib.parse import urlparse
behaviors = json.load(open(sys.argv[2]))
hits = {}
class H(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        path = urlparse(self.path).path
        spec = behaviors.get(path)
        if spec is None:
            self.send_response(404); self.end_headers(); self.wfile.write(b'unknown path'); return
        hits[path] = hits.get(path, 0) + 1
        entry = spec[min(hits[path], len(spec)) - 1]   # last entry repeats
        status, body = entry[0], entry[1]
        headers = entry[2] if len(entry) > 2 else {}
        self.send_response(status)
        for k, v in headers.items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body.encode())
    def log_message(self, *a):
        pass
http.server.HTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
PY
python3 "$WORK/mock.py" "$MOCK_PORT" "$WORK/behaviors.json" > /dev/null 2>&1 & MOCK_PID=$!
for i in $(seq 1 20); do
  code=$(curl -s --max-time 2 -o /dev/null -w '%{http_code}' -X POST "http://127.0.0.1:${MOCK_PORT}/ok_f" -d '{}' || echo 000)
  [ "$code" = "200" ] && break
  sleep 0.2
done
[ "$code" = "200" ] || fail "mock sandbox not reachable"

step "database + schema + topic + source + default channel"
docker exec "$PGC" psql -U postgres -qc "DROP DATABASE IF EXISTS ${DB} WITH (FORCE)" >/dev/null
docker exec "$PGC" psql -U postgres -qc "CREATE DATABASE ${DB}" >/dev/null
go run ./cmd/alert-migrate -dsn "$DSN" >/dev/null
TOPIC="alert.cmatrix.${RUN_ID}"
docker exec dev-kafka-1 kafka-topics --bootstrap-server localhost:29092 --create --topic "$TOPIC" --partitions 1 >/dev/null 2>&1 || true
TENANT="dddd0000-0000-0000-0000-0000000000c1"
SOURCE="dddd0000-0000-0000-0000-0000000000c2"
SRC_TOKEN="aps_cmatrix_${RUN_ID}"
SRC_HASH=$(python3 -c "import hashlib;print(hashlib.sha256('$SRC_TOKEN'.encode()).hexdigest())")
CHANNEL_ID="abab0000-0000-0000-0000-0000000000fa"
docker exec "$PGC" psql -U postgres -d "$DB" -qc "
INSERT INTO alert_sources (tenant_id, source_id, name, source_type, vendor_version, adapter_version, cluster_id, enabled, health_status)
VALUES ('$TENANT','$SOURCE','cmatrix','deepflow','7.2.4','x','c1',true,'unknown');
INSERT INTO source_credentials (tenant_id, source_id, token_hash) VALUES ('$TENANT','$SOURCE','$SRC_HASH');
INSERT INTO notification_channels (id, tenant_id, name, type, config, is_default)
VALUES ('$CHANNEL_ID','$TENANT','matrix','webhook','{\"webhook_url\":\"http://127.0.0.1:${MOCK_PORT}/ok_f\"}', true);" >/dev/null

step "api + worker (NOTIFY_MAX_ATTEMPTS=3, private endpoints allowed for the local sandbox)"
go build -o "$WORK/api" ./cmd/alert-api
go build -o "$WORK/worker" ./cmd/alert-worker
ALERT_PG_DSN="$DSN" ALERT_KAFKA_BROKERS="$BROKERS" ALERT_API_ADDR=":18878" ALERT_KAFKA_TOPIC="$TOPIC" \
  LOG_LEVEL="${DRILL_LOG_LEVEL:-error}" "$WORK/api" > "$WORK/api.log" 2>&1 & API_PID=$!
ALERT_PG_DSN="$DSN" ALERT_KAFKA_BROKERS="$BROKERS" ALERT_KAFKA_TOPIC="$TOPIC" \
  ALERT_KAFKA_GROUP="cmatrix-${RUN_ID}" ALERT_WORKER_ADDR=":18879" ALERT_STALE_AFTER=1h \
  ALERT_NOTIFY_MAX_ATTEMPTS=3 ALERT_ALLOW_PRIVATE_CHANNELS=true \
  LOG_LEVEL="${DRILL_LOG_LEVEL:-error}" "$WORK/worker" > "$WORK/worker.log" 2>&1 & WORKER_PID=$!
for i in $(seq 1 50); do curl -sf http://127.0.0.1:18878/healthz >/dev/null 2>&1 && break; sleep 0.2; done
curl -sf http://127.0.0.1:18878/healthz >/dev/null 2>&1 || fail "api did not come up"

# run_case <name> <channel-type> <path> <want-status> <want-attempts> <want-first-failure|->
run_case() {
  local name="$1" ctype="$2" path="$3" want_status="$4" want_attempts="$5" want_first="$6"
  docker exec "$PGC" psql -U postgres -d "$DB" -qc "
    UPDATE notification_channels SET type='$ctype',
      config='{\"webhook_url\":\"http://127.0.0.1:${MOCK_PORT}${path}\"}'::jsonb,
      updated_at=now() WHERE id='$CHANNEL_ID'" >/dev/null
  local code
  code=$(curl -s --max-time 5 -o /dev/null -w '%{http_code}' -X POST "http://127.0.0.1:18878/ingest/v1/events:batch" \
    -H 'Content-Type: application/json' -H "Authorization: Bearer ${SRC_TOKEN}" \
    --data-binary "{\"batch_id\":\"cmatrix-${RUN_ID}-${name}\",\"events\":[{\"kind\":1,\"signal\":1,\"severity\":1,\"alert_name\":\"CM ${name}\",\"event_key\":\"cm-${name}\",\"resource\":{\"resource_type\":\"pod\",\"resource_uid\":\"pod-${name}\",\"cluster_id\":\"c1\"},\"source\":{\"source_id\":\"$SOURCE\",\"external_rule_id\":\"rule-${name}\"}}]}")
  [ "$code" = "202" ] || fail "$name: push got HTTP $code (want 202)"

  # wait for the newest alert task to reach a terminal state
  local deadline=$(( $(date +%s) + 75 )) state=""
  while [ "$(date +%s)" -lt "$deadline" ]; do
    state=$(psql_q "SELECT status||'|'||attempts FROM notification_outbox WHERE subject_type='alert_instance' ORDER BY created_at DESC LIMIT 1" 2>/dev/null || echo "")
    case "$state" in
      sent\|*|failed\|*) break ;;
    esac
    sleep 1
  done
  local got_status="${state%%|*}" got_attempts="${state##*|}"
  [ "$got_status" = "$want_status" ] || fail "$name: status=$got_status want $want_status (state=$state)"
  [ "$got_attempts" = "$want_attempts" ] || fail "$name: attempts=$got_attempts want $want_attempts (state=$state)"

  # attempt audit rows for the newest task
  local rows first
  rows=$(psql_q "SELECT count(*) FROM notification_attempts WHERE task_id=(SELECT id FROM notification_outbox WHERE subject_type='alert_instance' ORDER BY created_at DESC LIMIT 1)")
  [ "$rows" = "$want_attempts" ] || fail "$name: attempt rows=$rows want $want_attempts"
  if [ "$want_first" != "-" ]; then
    first=$(psql_q "SELECT COALESCE(failure_code,'-') FROM notification_attempts WHERE task_id=(SELECT id FROM notification_outbox WHERE subject_type='alert_instance' ORDER BY created_at DESC LIMIT 1) ORDER BY attempt_no LIMIT 1")
    [ "$first" = "$want_first" ] || fail "$name: first attempt failure_code=$first want $want_first"
  fi
  echo "    PASS $name: status=$got_status attempts=$got_attempts"
}

step "matrix: success codes (1 attempt, sent)"
run_case ok-feishu    feishu   /ok_f   sent   1 -
run_case ok-dingtalk  dingtalk /ok_d   sent   1 -

step "matrix: rate-limit codes stay retryable (flip to success on attempt 2)"
run_case rl-feishu-9499      feishu   /rl_f   sent 2 retryable
run_case rl-feishu-99991400  feishu   /rl_f2  sent 2 retryable
run_case rl-dingtalk-130101  dingtalk /rl_d   sent 2 retryable

step "matrix: permanent codes fail fast (1 attempt, no empty retry burn)"
run_case perm-feishu    feishu   /perm_f failed 1 permanent
run_case perm-dingtalk  dingtalk /perm_d failed 1 permanent
run_case http-404       webhook  /h404   failed 1 permanent

step "matrix: retryable transport failures (flip to success on attempt 2)"
run_case http-5xx          webhook  /h5xx  sent 2 retryable
run_case http-429          webhook  /h429  sent 2 retryable
run_case feishu-unverified feishu   /empty sent 2 retryable

kill -0 "$WORKER_PID" 2>/dev/null || fail "worker died during the matrix (notifier must survive)"
echo "CHANNEL ERROR MATRIX DRILL PASS: 11/11 分类正确（成功/限流重试/永久快断/5xx/429/空体 unverified）"

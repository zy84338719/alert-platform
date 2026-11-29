#!/usr/bin/env bash
# EDGE 弱网 drill（P11 清单 #6 欠账：tc netem 的本地近似）。
# 弱链路用故障 HTTP 代理模拟（tc netem 需容器网络控制面，仍属 perf 集群）：
#   hostile 模式 = 延迟 + **每 2 个请求 1 个「已转发给中央、但 502 吞掉回执」**——
#   这是弱网最恶性的形态：中央已经应用了事件，edge 以为失败而重传（同 batchID）。
# 断言：
#   1) 弱链路期间 vendor 推送全部 202（WAL 吸收，edge 不拒收）；
#   2) 重传在 HTTP 层真实发生（代理转发数 > 事件数）；
#   3) receipts 恰好 == 事件数——重传的重复应用被 receipts 幂等吸收（恰一次），
#      零重复迁移；WAL 排空。
set -euo pipefail
cd "$(dirname "$0")/.."

BROKERS="${ALERT_TEST_KAFKA_BROKERS:-127.0.0.1:19092}"
RUN_ID="$(date +%s)"
WORK=".dev/edge-weaknet-${RUN_ID}"
DB="alert_ewnet_${RUN_ID}"
PGC="${ALERT_PG_CONTAINER:-dev-postgres-1}"
PROXY_PORT=18862
UPSTREAM="127.0.0.1:18860"
mkdir -p "$WORK/wal"

cleanup() {
  [ -n "${PROXY_PID:-}" ] && kill "$PROXY_PID" 2>/dev/null || true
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

step "flaky HTTP proxy on :${PROXY_PORT} (mode file: clean|hostile; hostile swallows acks on even requests)"
cat > "$WORK/proxy.py" << 'PY'
import http.server, http.client, sys, threading, time
mode_file, upstream, log_file = sys.argv[1], sys.argv[2], sys.argv[3]
host, port = upstream.split(":")
lock = threading.Lock()
n = 0
class H(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"  # one shot per request; no Content-Length needed
    def do_POST(self):
        global n
        with lock:
            n += 1
            idx = n
        mode = open(mode_file).read().strip()
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length)
        # forward upstream FIRST (the central applies the batch even when the
        # ack is swallowed afterwards — the classic weak-network duplicate)
        conn = http.client.HTTPConnection(host, int(port), timeout=10)
        try:
            conn.request("POST", self.path, body=body,
                         headers={k: v for k, v in self.headers.items()
                                  if k.lower() not in ("host", "connection", "content-length")})
            resp = conn.getresponse()
            resp.read()
            upstream_status = resp.status
        except Exception as e:
            upstream_status = 0
            outcome = "upstream-error"
        else:
            outcome = "relayed"
        conn.close()
        if mode == "hostile" and idx % 2 == 0:
            time.sleep(0.1)
            # swallow the ack: the central ALREADY applied it; the client sees failure
            self.send_response(502)
            self.end_headers()
            self.wfile.write(b"weaknet: ack swallowed")
            outcome = f"swallowed(upstream={upstream_status})"
        else:
            if mode == "hostile":
                time.sleep(0.2)   # slow link
            self.send_response(upstream_status if upstream_status else 502)
            self.end_headers()
            self.wfile.write(b"ok")
        with lock:
            open(log_file, "a").write(f"{idx} {self.path} {outcome}\n")
    def log_message(self, *a):
        pass
http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[4])), H).serve_forever()
PY
echo clean > "$WORK/mode"
: > "$WORK/proxy.log"
python3 "$WORK/proxy.py" "$WORK/mode" "$UPSTREAM" "$WORK/proxy.log" "$PROXY_PORT" > /dev/null 2>&1 & PROXY_PID=$!

step "database + schema + topic + identities"
docker exec "$PGC" psql -U postgres -qc "DROP DATABASE IF EXISTS ${DB} WITH (FORCE)" >/dev/null
docker exec "$PGC" psql -U postgres -qc "CREATE DATABASE ${DB}" >/dev/null
go run ./cmd/alert-migrate -dsn "$DSN" >/dev/null
TOPIC="alert.ewnet.${RUN_ID}"
docker exec dev-kafka-1 kafka-topics --bootstrap-server localhost:29092 --create --topic "$TOPIC" --partitions 1 >/dev/null 2>&1 || true
TENANT="eeee0000-0000-0000-0000-0000000000e1"
SOURCE="eeee0000-0000-0000-0000-0000000000e2"
VENDOR_TOKEN="aps_ewnet_vendor_${RUN_ID}"
VENDOR_HASH=$(python3 -c "import hashlib;print(hashlib.sha256('$VENDOR_TOKEN'.encode()).hexdigest())")
EDGE_ID="edge-ewnet-${RUN_ID}"
UPLINK_TOKEN="aps_ewnet_uplink_${RUN_ID}"
UPLINK_HASH=$(python3 -c "import hashlib;print(hashlib.sha256('$UPLINK_TOKEN'.encode()).hexdigest())")
docker exec "$PGC" psql -U postgres -d "$DB" -qc "
INSERT INTO alert_sources (tenant_id, source_id, name, source_type, vendor_version, adapter_version, cluster_id, enabled, health_status)
VALUES ('$TENANT','$SOURCE','ewnet-vendor','deepflow','7.2.4','v1','c1',true,'unknown');
INSERT INTO source_credentials (tenant_id, source_id, token_hash) VALUES ('$TENANT','$SOURCE','$VENDOR_HASH');
INSERT INTO edge_uplink_credentials (edge_id, tenant_id, token_hash, allowed_source_ids)
VALUES ('$EDGE_ID','$TENANT','$UPLINK_HASH',ARRAY['$SOURCE']::UUID[]);" >/dev/null
cat > "$WORK/edge-sources.json" << JSON
{"sources":[{"token_hash":"$VENDOR_HASH","tenant_id":"$TENANT","source_id":"$SOURCE","cluster_id":"c1","type":"deepflow"}]}
JSON

step "central api + worker + edge (edge uploads ride the proxy)"
go build -o "$WORK/api" ./cmd/alert-api
go build -o "$WORK/worker" ./cmd/alert-worker
go build -o "$WORK/edge" ./cmd/alert-edge
ALERT_PG_DSN="$DSN" ALERT_KAFKA_BROKERS="$BROKERS" ALERT_API_ADDR=":18860" ALERT_KAFKA_TOPIC="$TOPIC" \
  LOG_LEVEL="${DRILL_LOG_LEVEL:-error}" "$WORK/api" > "$WORK/api.log" 2>&1 & API_PID=$!
ALERT_PG_DSN="$DSN" ALERT_KAFKA_BROKERS="$BROKERS" ALERT_KAFKA_TOPIC="$TOPIC" \
  ALERT_KAFKA_GROUP="ewnet-${RUN_ID}" ALERT_WORKER_ADDR=":18861" ALERT_STALE_AFTER=1h \
  LOG_LEVEL="${DRILL_LOG_LEVEL:-error}" "$WORK/worker" > "$WORK/worker.log" 2>&1 & WORKER_PID=$!
ALERT_API_ORIGIN="http://127.0.0.1:${PROXY_PORT}" ALERT_EDGE_ADDR=":18863" \
  ALERT_EDGE_WAL_DIR="$WORK/wal" ALERT_EDGE_SOURCES_FILE="$WORK/edge-sources.json" \
  ALERT_EDGE_UPLINK_TOKEN="$UPLINK_TOKEN" ALERT_EDGE_ID="$EDGE_ID" \
  ALERT_HEARTBEAT_SOURCE_ID="$SOURCE" LOG_LEVEL="${DRILL_LOG_LEVEL:-error}" \
  "$WORK/edge" > "$WORK/edge.log" 2>&1 & EDGE_PID=$!
for i in $(seq 1 50); do curl -sf http://127.0.0.1:18860/healthz >/dev/null 2>&1 && break; sleep 0.2; done
curl -sf http://127.0.0.1:18860/healthz >/dev/null 2>&1 || fail "central api did not come up"
curl -sf http://127.0.0.1:18863/healthz >/dev/null 2>&1 || fail "edge did not come up"

feed() {
  local n="$1" now
  now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  curl -s --max-time 5 -o /dev/null -w '%{http_code}' -X POST \
    "http://127.0.0.1:18863/ingest/external/deepflow/v7_2/events" \
    -H "Authorization: Bearer ${VENDOR_TOKEN}" -H 'Content-Type: application/json' \
    --data-binary "{\"schema_version\":\"deepflow.bridge.v1\",\"source_id\":\"$SOURCE\",\"external_event_id\":\"ewnet-${RUN_ID}-$n\",\"policy_id\":\"p-ewnet\",\"event_level\":\"critical\",\"alert_name\":\"WeakNet $n\",\"target_key\":\"pod/$n\",\"occurred_at\":\"$now\",\"cluster_id\":\"c1\",\"entity_type\":\"pod\"}"
}

edge_pending() {
  curl -s --max-time 5 http://127.0.0.1:18863/edge/stats \
    | python3 -c "import json,sys; print(json.load(sys.stdin)['data']['wal_pending'])"
}

step "phase A: clean link — 5 batches land"
for i in $(seq 1 5); do
  code=$(feed "base-$i")
  [ "$code" = "202" ] || fail "clean push base-$i got HTTP $code (want 202)"
done
for i in $(seq 1 120); do
  R=$(psql_q "SELECT count(*) FROM event_receipts" 2>/dev/null || echo 0)
  [ "$R" -ge 5 ] && break
  sleep 0.5
done
[ "$(psql_q 'SELECT count(*) FROM event_receipts')" -ge 5 ] || fail "clean-link batches did not land"

step "phase B: hostile link (200ms latency + every 2nd ack swallowed) — 20 batches"
echo hostile > "$WORK/mode"
for i in $(seq 1 20); do
  code=$(feed "weak-$i")
  [ "$code" = "202" ] || fail "weak-link push weak-$i got HTTP $code (want 202: WAL absorbs)"
done
echo "    accepted on weak link: 20/20"

step "converge under impairment: WAL drains, receipts exactly-once"
deadline=$(( $(date +%s) + 180 ))
while [ "$(date +%s)" -lt "$deadline" ]; do
  PEND=$(edge_pending) || true
  R=$(psql_q "SELECT count(*) FROM event_receipts" 2>/dev/null || echo 0)
  [ "${PEND:-99}" = "0" ] && [ "$R" -ge 25 ] && break
  sleep 1
done
[ "$(edge_pending)" = "0" ] || fail "WAL did not drain on the weak link (wal_pending=$(edge_pending))"
R=$(psql_q "SELECT count(*) FROM event_receipts")
[ "$R" = "25" ] || fail "receipts=$R want exactly 25 (5 clean + 20 weak; retransmits must dedupe)"
TR=$(psql_q "SELECT count(*) FROM alert_transitions")
[ "$TR" -le "$R" ] || fail "transitions=$TR > receipts=$R (duplicate effects)"
DUP=$(psql_q "SELECT count(*) FROM (SELECT transition_id FROM alert_transitions GROUP BY transition_id HAVING count(*)>1) x")
[ "$DUP" = "0" ] || fail "duplicate transition ids after retransmission"

# the impairment must have actually bitten AND forced retransmission at HTTP level
SWALLOWED=$(grep -c "swallowed" "$WORK/proxy.log" || true)
FORWARDED=$(wc -l < "$WORK/proxy.log" | tr -d ' ')
[ "$SWALLOWED" -ge 1 ] || fail "proxy never swallowed an ack (impairment did not bite)"
[ "$FORWARDED" -gt 25 ] || fail "proxy forwarded=$FORWARDED <= 25 (no retransmission happened — drill proved nothing)"
echo "    forwarded=${FORWARDED} swallowed=${SWALLOWED} receipts=$R transitions=$TR"
echo "EDGE WEAKNET DRILL PASS: 弱链路 20/20 吸收、重传真实发生（${SWALLOWED} 次吞回执）、receipts 恰 25 幂等收敛零重复"

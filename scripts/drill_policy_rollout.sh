#!/usr/bin/env bash
# P12-007 rollout drill: shadow -> partial -> full -> promote, with a rollback
# back to shadow. At EVERY stage the previously active route keeps delivering
# (existing notifications are never disturbed) and shadow matches are audited
# instead of sent.
#
# Prereq: make dev-deps. Overrides: ALERT_TEST_PG_DSN / ALERT_TEST_KAFKA_BROKERS
# / ALERT_PG_CONTAINER.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
RUN_ID="$(date +%s)"
PG_BASE="${ALERT_TEST_PG_DSN:-postgres://postgres:postgres@127.0.0.1:55432/alert_platform?sslmode=disable}"
BROKERS="${ALERT_TEST_KAFKA_BROKERS:-127.0.0.1:19092}"
PGC="${ALERT_PG_CONTAINER:-dev-postgres-1}"
DB="alert_rollout_${RUN_ID}"
DSN="${PG_BASE%/*}/${DB}?sslmode=disable"
WORK="$(mktemp -d)"
API_PORT=18870
WORKER_PORT=18871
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

step "dedicated database + schema + topic + source + token"
# The source is seeded with an EMPTY cluster: ingest identity binding overwrites
# the event cluster when the credential carries one (registry-authoritative), and
# this drill needs per-event clusters (c1 vs c2) to exercise the selector.
docker exec "$PGC" psql -U postgres -qc "DROP DATABASE IF EXISTS ${DB} WITH (FORCE)" >/dev/null
docker exec "$PGC" psql -U postgres -qc "CREATE DATABASE ${DB}" >/dev/null
go run ./cmd/alert-migrate -dsn "$DSN" >/dev/null
TOPIC="alert.rollout.${RUN_ID}"
docker exec dev-kafka-1 kafka-topics --bootstrap-server localhost:29092 \
  --create --if-not-exists --topic "$TOPIC" --partitions 1 >/dev/null 2>&1 || true
TENANT="eeee0000-0000-0000-0000-0000000000d1"
SOURCE="eeee0000-0000-0000-0000-0000000000d2"
SRC_TOKEN="aps_rollout_${RUN_ID}"
USR_TOKEN="usr_rollout_${RUN_ID}"
docker exec "$PGC" psql -U postgres -d "$DB" -qc "
INSERT INTO alert_sources (tenant_id, source_id, name, source_type, vendor_version, adapter_version, cluster_id, enabled, health_status)
VALUES ('$TENANT','$SOURCE','rollout','deepflow','7.2.4','x','',true,'unknown');
INSERT INTO source_credentials (tenant_id, source_id, token_hash)
VALUES ('$TENANT','$SOURCE', encode(sha256('${SRC_TOKEN}'::bytea),'hex'));
INSERT INTO platform_tokens (tenant_id, actor_id, role, token_hash)
VALUES ('$TENANT','rollout-drill','platform_admin', encode(sha256('platform-token/v1|${USR_TOKEN}'::bytea),'hex'));" >/dev/null

step "api + worker"
go build -o "$WORK/api" ./cmd/alert-api
go build -o "$WORK/worker" ./cmd/alert-worker
ALERT_PG_DSN="$DSN" ALERT_KAFKA_BROKERS="$BROKERS" ALERT_API_ADDR=":${API_PORT}" \
  ALERT_KAFKA_TOPIC="$TOPIC" ALERT_ALLOW_PRIVATE_CHANNELS=true \
  LOG_LEVEL="${DRILL_LOG_LEVEL:-error}" "$WORK/api" > "$WORK/api.log" 2>&1 & API_PID=$!
ALERT_PG_DSN="$DSN" ALERT_KAFKA_BROKERS="$BROKERS" ALERT_KAFKA_TOPIC="$TOPIC" \
  ALERT_KAFKA_GROUP="rollout-${RUN_ID}" ALERT_WORKER_ADDR=":${WORKER_PORT}" \
  ALERT_STALE_AFTER=1h ALERT_ALLOW_PRIVATE_CHANNELS=true \
  LOG_LEVEL="${DRILL_LOG_LEVEL:-error}" "$WORK/worker" > "$WORK/worker.log" 2>&1 & WORKER_PID=$!
for i in $(seq 1 50); do curl -sf "http://127.0.0.1:${API_PORT}/healthz" >/dev/null 2>&1 && break; sleep 0.2; done
curl -sf "http://127.0.0.1:${API_PORT}/healthz" >/dev/null || fail "api did not come up"

api() { # api METHOD PATH [BODY]
  local method="$1" path="$2" body="${3:-}"
  if [ -n "$body" ]; then
    curl -s -X "$method" "http://127.0.0.1:${API_PORT}${path}" \
      -H "Authorization: Bearer ${USR_TOKEN}" -H 'Content-Type: application/json' -d "$body"
  else
    curl -s -X "$method" "http://127.0.0.1:${API_PORT}${path}" -H "Authorization: Bearer ${USR_TOKEN}"
  fi
}
json_field() { python3 -c "import json,sys;d=json.load(sys.stdin);print(d.get('data',{}).get('$1',''))"; }

step "channels (old=A, new=B) + routes (old priority 10, new priority 5)"
CH_A=$(api POST /channels/v1 '{"name":"old","type":"webhook","webhook_url":"http://127.0.0.1:19995/a","is_default":true}' \
  | python3 -c "import json,sys;d=json.load(sys.stdin).get('data',{}).get('channel',{});print(d.get('channel_id',''))")
CH_B=$(api POST /channels/v1 '{"name":"new","type":"webhook","webhook_url":"http://127.0.0.1:19995/b"}' \
  | python3 -c "import json,sys;d=json.load(sys.stdin).get('data',{}).get('channel',{});print(d.get('channel_id',''))")
[ -n "$CH_A" ] && [ -n "$CH_B" ] || fail "channels not created"
OLD_ROUTE=$(api POST /policies/v1/routes "{\"priority\":10,\"matchers\":[{\"name\":\"ns\",\"operation\":\"EQ\",\"value\":\"demo\"}],\"receiver_ids\":[\"$CH_A\"]}" | json_field policy_id)
NEW_ROUTE=$(api POST /policies/v1/routes "{\"priority\":5,\"matchers\":[{\"name\":\"ns\",\"operation\":\"EQ\",\"value\":\"demo\"}],\"receiver_ids\":[\"$CH_B\"]}" | json_field policy_id)
[ -n "$OLD_ROUTE" ] && [ -n "$NEW_ROUTE" ] || fail "routes not created"

ingest() { # ingest EVENT_ID CLUSTER
  local ev="$1" cluster="$2"
  local code
  code=$(curl -s --max-time 5 -o "$WORK/post.out" -w '%{http_code}' \
    -X POST "http://127.0.0.1:${API_PORT}/ingest/v1/events:batch" \
    -H 'Content-Type: application/json' -H "Authorization: Bearer ${SRC_TOKEN}" \
    --data-binary "{\"batch_id\":\"roll-${ev}-${RUN_ID}\",\"events\":[
      {\"kind\":1,\"signal\":1,\"severity\":1,\"alert_name\":\"Rollout ${ev}\",\"event_key\":\"${ev}-${RUN_ID}\",
       \"resource\":{\"resource_type\":\"pod\",\"resource_uid\":\"uid-${ev}\",\"cluster_id\":\"${cluster}\"},
       \"source\":{\"source_id\":\"$SOURCE\",\"external_rule_id\":\"rule-${ev}\"},
       \"labels\":{\"ns\":\"demo\"}}]}")
  [ "$code" = "202" ] || { cat "$WORK/post.out"; fail "ingest ${ev} -> ${code}"; }
}
wait_channel() { # wait_channel EVENT WANT_CHANNEL
  local ev="$1" want="$2" got=""
  for i in $(seq 1 60); do
    got=$(psql_q "SELECT o.channel_id::text FROM notification_outbox o
      JOIN alert_transitions t ON t.alert_instance_id = o.alert_instance_id
      WHERE t.event_id='${ev}-${RUN_ID}' ORDER BY o.created_at LIMIT 1")
    [ "$got" = "$want" ] && return 0
    sleep 0.5
  done
  fail "event ${ev}: channel=${got}, want ${want}"
}
shadow_count() {
  psql_q "SELECT count(*) FROM audit_logs WHERE operation='policy.rollout_shadow' AND object_id='${NEW_ROUTE}'"
}

step "round 1 (shadow): old route delivers, new route records a would-be match"
api POST /policies/v1/rollouts "{\"policy_id\":\"$NEW_ROUTE\",\"stage\":\"shadow\"}" >/dev/null
ingest r1 c1
wait_channel r1 "$CH_A"
[ "$(shadow_count)" = "1" ] || fail "shadow audit missing (count=$(shadow_count))"
echo "    r1 -> old channel; shadow audit=1"

step "round 2 (partial 100% on c1): c1 -> new, c2 -> old; preview reports the surface"
api POST /policies/v1/rollouts "{\"policy_id\":\"$NEW_ROUTE\",\"stage\":\"partial\",\"clusters\":[\"c1\"],\"percent\":100}" >/dev/null
ingest r2 c1
wait_channel r2 "$CH_B"
ingest r3 c2
wait_channel r3 "$CH_A"
PREVIEW=$(api GET "/policies/v1/rollouts/${NEW_ROUTE}/preview")
PM=$(echo "$PREVIEW" | python3 -c "import json,sys;d=json.load(sys.stdin).get('data',{});print(d.get('matched',-1))")
PS=$(echo "$PREVIEW" | python3 -c "import json,sys;d=json.load(sys.stdin).get('data',{});print(d.get('selected',-1))")
[ "$PM" = "3" ] && [ "$PS" = "2" ] || fail "preview matched/selected=${PM}/${PS}, want 3/2"
echo "    r2 -> new channel; r3 -> old channel; preview matched=3 selected=2"

step "round 3 (rollback to shadow): c1 delivers via the old route again"
api POST /policies/v1/rollouts "{\"policy_id\":\"$NEW_ROUTE\",\"stage\":\"shadow\"}" >/dev/null
ingest r4 c1
wait_channel r4 "$CH_A"
[ "$(shadow_count)" = "2" ] || fail "shadow audit after rollback=$(shadow_count), want 2"
echo "    r4 -> old channel; shadow audit=2 (rollback clean)"

step "round 4 (full -> promote): new route delivers everywhere it matches"
api POST /policies/v1/rollouts "{\"policy_id\":\"$NEW_ROUTE\",\"stage\":\"full\"}" >/dev/null
ingest r5 c1
wait_channel r5 "$CH_B"
api DELETE "/policies/v1/rollouts/${NEW_ROUTE}" >/dev/null
ingest r6 c2
wait_channel r6 "$CH_B"
echo "    r5/r6 -> new channel (full + promoted)"

echo "POLICY ROLLOUT DRILL PASS: shadow/partial/rollback/full/promote 五阶段语义正确，灰度期间旧路由始终可投递（既有通知零打扰），shadow 匹配可审计"
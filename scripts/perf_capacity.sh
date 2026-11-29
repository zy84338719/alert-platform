#!/usr/bin/env bash
# PERF-001/P11 capacity run (local scale, real processes): steady load then a
# burst against the local compose stack (PG 55432 / Kafka 19092). Reports push
# + end-to-end percentiles and error rates; PG IO note included. P11 raised
# the profile from 100/2000 EPS to STEADY_EPS/BURST_EPS below; a 10-minute
# steady evidence run: STEADY_DURATION=600s scripts/perf_capacity.sh. The
# full perf-cluster matrix still belongs on the perf cluster.
set -euo pipefail
cd "$(dirname "$0")/.."

PG_DSN="${ALERT_TEST_PG_DSN:-postgres://postgres:postgres@127.0.0.1:55432/alert_platform?sslmode=disable}"
PG_CONTAINER="${ALERT_PG_CONTAINER:-dev-postgres-1}"
BROKERS="${ALERT_TEST_KAFKA_BROKERS:-127.0.0.1:19092}"
RUN_ID="$(date +%s)"
# P11 capacity matrix defaults: 500 EPS sustained receive, 5000 EPS burst.
STEADY_EPS="${STEADY_EPS:-500}"
BURST_EPS="${BURST_EPS:-5000}"
# Horizontal-scaling proof (docs/12 P11 runbook): PARTITIONS x WORKERS on one
# consumer group. Default keeps the historical 3-partition/1-worker shape.
PARTITIONS="${PARTITIONS:-3}"
WORKERS="${WORKERS:-1}"
STEADY_DURATION="${STEADY_DURATION:-120s}"
BURST_DURATION="${BURST_DURATION:-60s}"
DRAIN_WAIT="${DRAIN_WAIT:-5}"
# SKIP_BURST=1 skips the burst phase (long-peak cells want a pure sustained run).
SKIP_BURST="${SKIP_BURST:-0}"
DB="alert_perf_${RUN_ID}"
WORK=".dev/perf-${RUN_ID}"
mkdir -p "$WORK"

cleanup() {
  # Kill EVERY worker replica (WORKERS>1 fans out WORKER_PIDS), not just the
  # first — a leaked worker keeps consuming the disposable topic after the
  # run and skews the next matrix cell's numbers.
  for pid in "${WORKER_PIDS[@]:-}"; do
    [ -n "$pid" ] && kill "$pid" 2>/dev/null || true
  done
  [ -n "${API_PID:-}" ] && kill "$API_PID" 2>/dev/null || true
  rm -rf "$WORK"
  docker exec "$PG_CONTAINER" psql -U postgres -qc "DROP DATABASE IF EXISTS ${DB} WITH (FORCE)" >/dev/null 2>&1 || true
}
trap cleanup EXIT

DSN_BASE="${PG_DSN%%\?*}"; TARGET_DSN="${DSN_BASE%/*}/${DB}?sslmode=disable"
echo "==> disposable perf database + schema"
docker exec "$PG_CONTAINER" psql -U postgres -qc "DROP DATABASE IF EXISTS ${DB} WITH (FORCE)" >/dev/null
docker exec "$PG_CONTAINER" psql -U postgres -qc "CREATE DATABASE ${DB}" >/dev/null
go run ./cmd/alert-migrate -dsn "$TARGET_DSN" >/dev/null
# P7-P0-03: /ingest/v1 is credential-gated. Register the perf source and its
# token so the load generator drives a REAL authorized push path (random
# unauthenticated identities would 401/403 and void the numbers).
PERF_TENANT="11112222-0000-0000-0000-000000000001"
PERF_SOURCE="11112222-0000-0000-0000-0000000000a1"
PERF_TOKEN="aps_perf_${RUN_ID}"
docker exec "$PG_CONTAINER" psql -U postgres -d "$DB" -qc "INSERT INTO alert_sources (tenant_id, source_id, name, source_type, vendor_version, adapter_version, cluster_id, enabled, health_status) VALUES ('$PERF_TENANT','$PERF_SOURCE','perf-loadgen','deepflow','7.2.4','v1','perf',true,'unknown')" >/dev/null
docker exec "$PG_CONTAINER" psql -U postgres -d "$DB" -qc "INSERT INTO source_credentials (tenant_id, source_id, token_hash) VALUES ('$PERF_TENANT','$PERF_SOURCE', encode(sha256('$PERF_TOKEN'::bytea),'hex'))" >/dev/null
echo "==> perf source registered: tenant=$PERF_TENANT source=$PERF_SOURCE"
docker exec dev-kafka-1 kafka-topics --bootstrap-server localhost:29092 --create --topic "alert.perf.${RUN_ID}" --partitions "${PARTITIONS}" >/dev/null 2>&1 || true
# Quarantine + lifecycle targets (compose Kafka has auto-create disabled).
for t in alert.dlq.v1 alert.lifecycle.v1; do
  docker exec dev-kafka-1 kafka-topics --bootstrap-server localhost:29092 --create --if-not-exists --topic "$t" --partitions "${PARTITIONS}" >/dev/null 2>&1 || true
done

go build -o "$WORK/api" ./cmd/alert-api
go build -o "$WORK/worker" ./cmd/alert-worker
go build -o "$WORK/loadgen" ./cmd/loadgen

echo "==> run config: STEADY=${STEADY_EPS}x${STEADY_DURATION} BURST=$([ "$SKIP_BURST" = 1 ] && echo skipped || echo "${BURST_EPS}x${BURST_DURATION}") PARTITIONS=${PARTITIONS} WORKERS=${WORKERS}"
echo "==> start api + ${WORKERS} worker(s) (one consumer group, local scale)"
ALERT_PG_DSN="$TARGET_DSN" ALERT_KAFKA_BROKERS="$BROKERS" ALERT_API_ADDR=":18400" \
  ALERT_KAFKA_TOPIC="alert.perf.${RUN_ID}" LOG_LEVEL=error "$WORK/api" > "$WORK/api.log" 2>&1 & API_PID=$!
WORKER_PIDS=()
for i in $(seq 1 "$WORKERS"); do
  ALERT_PG_DSN="$TARGET_DSN" ALERT_KAFKA_BROKERS="$BROKERS" ALERT_KAFKA_TOPIC="alert.perf.${RUN_ID}" \
    ALERT_KAFKA_GROUP="perf-${RUN_ID}" ALERT_WORKER_ADDR=":1840${i}" ALERT_STALE_AFTER=1h LOG_LEVEL=error \
    "$WORK/worker" > "$WORK/worker-${i}.log" 2>&1 & WORKER_PIDS+=($!)
done
WORKER_PID="${WORKER_PIDS[0]}"
for i in $(seq 1 50); do curl -sf "http://127.0.0.1:18400/healthz" >/dev/null 2>&1 && break; sleep 0.2; done

echo "==> steady ${STEADY_EPS} EPS for ${STEADY_DURATION}"
"$WORK/loadgen" -api http://127.0.0.1:18400 -eps "$STEADY_EPS" -d "$STEADY_DURATION" -pg "$TARGET_DSN" \
  -token "$PERF_TOKEN" -tenant "$PERF_TENANT" -source "$PERF_SOURCE" | tee "$WORK/steady.txt"
if [ "$SKIP_BURST" != 1 ]; then
  echo "==> burst ${BURST_EPS} EPS for ${BURST_DURATION} (local scale; full 10min on perf cluster)"
  "$WORK/loadgen" -api http://127.0.0.1:18400 -eps "$BURST_EPS" -d "$BURST_DURATION" -burst -pg "$TARGET_DSN" \
    -token "$PERF_TOKEN" -tenant "$PERF_TENANT" -source "$PERF_SOURCE" | tee "$WORK/burst.txt"
else
  echo "==> burst phase skipped (SKIP_BURST=1)"
fi

echo "==> post-run invariants (drain wait ${DRAIN_WAIT}s)"
sleep "$DRAIN_WAIT"
docker exec "$PG_CONTAINER" psql -U postgres -d "$DB" -qtAc "SELECT 'instances='||count(*) FROM alert_instances"
docker exec "$PG_CONTAINER" psql -U postgres -d "$DB" -qtAc "SELECT 'receipts='||count(*) FROM event_receipts"
docker exec "$PG_CONTAINER" psql -U postgres -d "$DB" -qtAc "SELECT 'transitions='||count(*) FROM alert_transitions"
docker exec dev-kafka-1 kafka-consumer-groups --bootstrap-server localhost:29092 --describe --group "perf-${RUN_ID}" 2>/dev/null | head -4 || true

echo "PERF LOCAL RUN COMPLETE (artifacts: $WORK)"

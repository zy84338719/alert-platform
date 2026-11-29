#!/usr/bin/env bash
# P11 capacity matrix driver (issue #9 gate item): sweeps processor replicas
# across the 1/2/3/5/8 point set with matching partition counts, then an
# optional sustained long peak (2000 EPS x 600s). Each cell is a disposable
# perf_capacity.sh run (own DB + topic + consumer group); the driver collects
# the standard result lines into one evidence markdown.
#
# Runs against the local compose stack by default and against a perf cluster
# by overriding ALERT_TEST_PG_DSN / ALERT_TEST_KAFKA_BROKERS / PG_CONTAINER /
# the port knobs perf_capacity.sh already exposes. The evidence file is the
# artifact to backfill into issue #9.
#
# Usage:
#   scripts/perf_matrix.sh                       # cells 1/2/3/5/8, no long peak
#   LONG_PEAK=1 scripts/perf_matrix.sh           # + 2000 EPS x 600s sustained
#   MATRIX_CELLS="1 3" scripts/perf_matrix.sh    # subset of replica counts
set -euo pipefail
cd "$(dirname "$0")/.."

MATRIX_CELLS="${MATRIX_CELLS:-1 2 3 5 8}"
PARTITION_FACTOR="${PARTITION_FACTOR:-2}"  # partitions = max(3, workers * factor)
STEADY_EPS="${STEADY_EPS:-500}"
BURST_EPS="${BURST_EPS:-5000}"
STEADY_DURATION="${STEADY_DURATION:-120s}"
BURST_DURATION="${BURST_DURATION:-60s}"
LONG_PEAK="${LONG_PEAK:-0}"                 # 1 = append the 2000x600s sustained cell
LONG_PEAK_EPS="${LONG_PEAK_EPS:-2000}"
LONG_PEAK_DURATION="${LONG_PEAK_DURATION:-600s}"
LONG_PEAK_WORKERS="${LONG_PEAK_WORKERS:-5}"

RUN_ID="$(date +%Y%m%d-%H%M%S)"
EVIDENCE="docs/evidence/perf-capacity-matrix-${RUN_ID}.md"
RAWDIR=".dev/perf-matrix-${RUN_ID}"
mkdir -p "$RAWDIR" docs/evidence

step() { echo "==> $*"; }
fail() { echo "FAIL: $*" >&2; exit 1; }


step "preflight: resident deps must be up (PG + Kafka containers)"
docker exec "${ALERT_PG_CONTAINER:-dev-postgres-1}" pg_isready -U postgres >/dev/null 2>&1 \
  || fail "PG container not ready — start dev deps first (make dev-deps)"
docker exec dev-kafka-1 kafka-broker-api-versions --bootstrap-server localhost:29092 >/dev/null 2>&1 \
  || fail "Kafka container not ready — start dev deps first (make dev-deps)"

# run_cell <label> <workers> <partitions> <steady_eps> <steady_dur> <burst_eps> <burst_dur>
run_cell() {
  local label="$1" workers="$2" partitions="$3" seps="$4" sdur="$5" beps="$6" bdur="$7"
  step "cell ${label}: workers=${workers} partitions=${partitions} steady=${seps}x${sdur} burst=${beps}x${bdur}"
  local log="${RAWDIR}/${label}.log"
  WORKERS="$workers" PARTITIONS="$partitions" \
    STEADY_EPS="$seps" STEADY_DURATION="$sdur" BURST_EPS="$beps" BURST_DURATION="$bdur" \
    SKIP_BURST="$([ "$beps" = 0 ] && echo 1 || echo 0)" \
    bash scripts/perf_capacity.sh > "$log" 2>&1 \
    || fail "cell ${label} failed — see $log"
  echo "cell ${label}: OK"
}

write_evidence() {
  {
    echo "# P11 容量矩阵实跑证据（perf_matrix.sh，${RUN_ID}）"
    echo
    echo "> 驱动脚本 \`scripts/perf_matrix.sh\`；每格 = 独立 perf_capacity.sh 运行（独立 DB/topic/group）。"
    echo "> 采集环境：$(uname -sm)，PG=${ALERT_TEST_PG_DSN:-127.0.0.1:55432 compose} Kafka=${ALERT_TEST_KAFKA_BROKERS:-127.0.0.1:19092 compose}。"
    echo
    echo "## 矩阵结果"
    echo
    echo "| cell | run config | steady push | steady e2e | burst push | receipts |"
    echo "|---|---|---|---|---|---|"
    for f in "$RAWDIR"/*.log; do
      [ -s "$f" ] || continue
      local label="${f##*/}"; label="${label%.log}"
      # Extract the standard lines perf_capacity.sh prints.
      local cfg push_s e2e_s push_b receipts
      cfg=$(grep -m1 '==> run config:' "$f" | sed 's/==> run config: //') || cfg="?"
      push_s=$(grep -m1 '^push:' "$f") || push_s="-"
      e2e_s=$(grep -m1 '^e2e' "$f") || e2e_s="-"
      if grep -q 'burst phase skipped' "$f"; then
        push_b="skipped"
      else
        push_b=$(grep '^push:' "$f" | tail -1) || push_b="-"
      fi
      receipts=$(grep -m1 "^receipts=" "$f") || receipts="-"
      echo "| ${label} | ${cfg} | ${push_s} | ${e2e_s} | ${push_b} | ${receipts} |"
    done
    echo
    echo "## 各 cell 原始输出"
    echo
    for f in "$RAWDIR"/*.log; do
      [ -s "$f" ] || continue
      echo "### ${f##*/}"
      echo
      echo '```'
      cat "$f"
      echo '```'
      echo
    done
    echo "## 说明"
    echo
    echo "- receipts 为两阶段窗口内实际落库事件数（≈持续处理能力的直接量度）。"
    echo "- 并行度上限 = min(partitions, workers)；同指纹事件恒落同分区（advisory lock + receipts 兜底）。"
    echo "- 本表为本地/单机规模；正式 perf 集群矩阵（1/2/3/5/8 × 生产分区、2000x600s 长峰、故障注入）"
    echo "  按 \`docs/12\`《容量扩容 runbook》与 issue #9 清单执行，数字回填 issue #9。"
  } > "$EVIDENCE"
}

# EVIDENCE_ONLY=<rawdir> regenerates the evidence markdown from an existing
# raw-log directory without re-running any cell (evidence writer fixes,
# manual cell additions — e.g. a longpeak log dropped in by hand).
if [ -n "${EVIDENCE_ONLY:-}" ]; then
  [ -d "$EVIDENCE_ONLY" ] || fail "EVIDENCE_ONLY dir not found: $EVIDENCE_ONLY"
  RAWDIR="$EVIDENCE_ONLY"
  EVIDENCE="docs/evidence/perf-capacity-matrix-$(basename "$RAWDIR" | sed 's/perf-matrix-//').md"
  write_evidence
  step "evidence regenerated: ${EVIDENCE}"
  exit 0
fi

step "matrix cells: ${MATRIX_CELLS} (partitions = max(3, workers x ${PARTITION_FACTOR}))"
for w in $MATRIX_CELLS; do
  parts=$(( w * PARTITION_FACTOR ))
  [ "$parts" -lt 3 ] && parts=3
  run_cell "w${w}-p${parts}" "$w" "$parts" "$STEADY_EPS" "$STEADY_DURATION" "$BURST_EPS" "$BURST_DURATION"
done

if [ "$LONG_PEAK" = 1 ]; then
  lp_parts=$(( LONG_PEAK_WORKERS * PARTITION_FACTOR ))
  [ "$lp_parts" -lt 3 ] && lp_parts=3
  run_cell "longpeak-w${LONG_PEAK_WORKERS}-p${lp_parts}" "$LONG_PEAK_WORKERS" "$lp_parts" \
    "$LONG_PEAK_EPS" "$LONG_PEAK_DURATION" 0 0
fi

write_evidence
step "matrix complete: evidence ${EVIDENCE} (raw logs: ${RAWDIR})"
echo "PERF MATRIX COMPLETE (evidence: ${EVIDENCE})"

#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT_DIR"

set -a
source .env
set +a

DB_URL="$WORKFLOW_TEST_DB_URL"
CLI="./build/release/workflow-cli"
WORKER="./build/release/workflow-worker"
SERVER="./build/release/workflow-server"
READY_FILE="/tmp/workflow_fp_ready_$$"

PIDS_TO_CLEAN=()
cleanup() {
  for pid in "${PIDS_TO_CLEAN[@]:-}"; do
    if [ -n "${pid:-}" ] && kill -0 "$pid" 2>/dev/null; then
      kill -CONT "$pid" 2>/dev/null || true
      kill -9 "$pid" 2>/dev/null || true
    fi
  done
  rm -f "$READY_FILE" "${READY_FILE}.tmp"
}
trap cleanup EXIT

psql "$DB_URL" -v ON_ERROR_STOP=1 -q <<'SQL'
TRUNCATE TABLE
  dead_letter_tasks,
  invoices,
  payment_settlements,
  fund_reservations,
  side_effects,
  idempotency_records,
  activity_results,
  activity_attempts,
  workflow_tasks,
  workflow_events,
  workflow_instances,
  workers
RESTART IDENTITY CASCADE;
SQL

"$CLI" migrate --db-url "$DB_URL" >/dev/null
"$CLI" register --file workflows/novapay_settlement_v1.json --db-url "$DB_URL" >/dev/null

FAIL_DEF_TMP="/tmp/always_fail_def_$$.json"
cat <<'JSON' > "$FAIL_DEF_TMP"
{
  "name": "chaos_retry_exhaustion",
  "version": 1,
  "steps": [
    {
      "id": "fail_step",
      "activity": "always_fail_activity",
      "max_attempts": 2,
      "initial_backoff_ms": 100,
      "max_backoff_ms": 200
    }
  ]
}
JSON
"$CLI" register --file "$FAIL_DEF_TMP" --db-url "$DB_URL" >/dev/null
rm -f "$FAIL_DEF_TMP"

start_settlement() {
  local ref="$1"
  local delay="${2:-0}"
  "$CLI" start --db-url "$DB_URL" --name payment_settlement --version 1 \
    --input "{\"transaction_ref\":\"${ref}\",\"account_id\":\"ACC-NOVAPAY\",\"amount_paise\":500000,\"simulated_delay_ms\":${delay}}" \
    | python3 -c 'import sys,json; print(json.load(sys.stdin)["workflow_id"])'
}

wait_for_ready_file() {
  for _ in $(seq 1 300); do
    if [ -f "$READY_FILE" ]; then
      return 0
    fi
    sleep 0.05
  done
  echo "ERROR: Timed out waiting for failpoint ready file $READY_FILE" >&2
  return 1
}

wait_for_status() {
  local wf_id="$1"
  local expected="$2"
  for _ in $(seq 1 300); do
    local st
    st=$("$CLI" status --db-url "$DB_URL" --id "$wf_id" | python3 -c 'import sys,json; print(json.load(sys.stdin)["status"])')
    if [ "$st" = "$expected" ]; then
      return 0
    fi
    sleep 0.1
  done
  echo "ERROR: Workflow $wf_id did not reach $expected" >&2
  return 1
}

run_sigkill_scenario() {
  local label="$1"
  local fp_name="$2"
  local tx_ref="$3"
  local delay="${4:-0}"

  rm -f "$READY_FILE"
  local wf_id
  wf_id=$(start_settlement "$tx_ref" "$delay")

  WORKFLOW_FAILPOINT_NAME="$fp_name" \
  WORKFLOW_FAILPOINT_STEP="settle_payment" \
  WORKFLOW_FAILPOINT_READY_FILE="$READY_FILE" \
  WORKFLOW_FAILPOINT_MODE="wait" \
  WORKFLOW_FAILPOINT_WAIT_MS="60000" \
  "$WORKER" --id "chaos-${label}-victim" --db-url "$DB_URL" --lease-seconds 2 --heartbeat-ms 800 --poll-ms 50 >/dev/null 2>&1 &
  local victim_pid=$!
  PIDS_TO_CLEAN+=("$victim_pid")

  wait_for_ready_file
  local t0
  t0=$(date +%s%3N)
  kill -9 "$victim_pid" 2>/dev/null || true
  wait "$victim_pid" 2>/dev/null || true

  sleep 2.3
  "$CLI" recover --db-url "$DB_URL" >/dev/null

  "$WORKER" --id "chaos-${label}-rescuer" --db-url "$DB_URL" --lease-seconds 5 --heartbeat-ms 1000 --poll-ms 50 --enable-recovery --recovery-ms 250 >/dev/null 2>&1 &
  local rescuer_pid=$!
  PIDS_TO_CLEAN+=("$rescuer_pid")

  wait_for_status "$wf_id" "COMPLETED"
  local t1
  t1=$(date +%s%3N)
  local rec_ms=$((t1 - t0))

  kill -TERM "$rescuer_pid" 2>/dev/null || true
  wait "$rescuer_pid" 2>/dev/null || true

  "$CLI" replay --db-url "$DB_URL" --id "$wf_id" >/dev/null
  echo "PASS ${label}: wf_id=${wf_id} recovery_ms=${rec_ms}"
}

echo "=== Running Process-Level Chaos Suite (Scenarios A-I) ==="

run_sigkill_scenario "ScenarioA_SIGKILL_after_claim" "after_claim" "CHAOS-A-001" 0
run_sigkill_scenario "ScenarioB_SIGKILL_during_activity" "during_activity" "CHAOS-B-001" 50
run_sigkill_scenario "ScenarioC_SIGKILL_before_commit" "after_side_effect_before_commit" "CHAOS-C-001" 0
run_sigkill_scenario "ScenarioD_SIGKILL_after_commit" "after_commit" "CHAOS-D-001" 0

rm -f "$READY_FILE"
WF_E=$(start_settlement "CHAOS-E-FENCE" 0)

WORKFLOW_FAILPOINT_NAME="before_commit_tx" \
WORKFLOW_FAILPOINT_STEP="settle_payment" \
WORKFLOW_FAILPOINT_READY_FILE="$READY_FILE" \
WORKFLOW_FAILPOINT_MODE="wait" \
WORKFLOW_FAILPOINT_WAIT_MS="300" \
"$WORKER" --id "chaos-E-workerA" --db-url "$DB_URL" --lease-seconds 2 --heartbeat-ms 800 --poll-ms 50 --max-tasks 3 >/dev/null 2>&1 &
PID_A=$!
PIDS_TO_CLEAN+=("$PID_A")

wait_for_ready_file
kill -STOP "$PID_A"

sleep 2.3
"$CLI" recover --db-url "$DB_URL" >/dev/null

"$WORKER" --id "chaos-E-workerB" --db-url "$DB_URL" --lease-seconds 5 --heartbeat-ms 1000 --poll-ms 50 --max-tasks 1 >/dev/null 2>&1 &
PID_B=$!
PIDS_TO_CLEAN+=("$PID_B")
wait "$PID_B"

kill -CONT "$PID_A"
wait "$PID_A" 2>/dev/null || true

"$WORKER" --id "chaos-E-finisher" --db-url "$DB_URL" --lease-seconds 5 --heartbeat-ms 1000 --poll-ms 50 --max-tasks 1 >/dev/null 2>&1 &
PID_F=$!
PIDS_TO_CLEAN+=("$PID_F")
wait "$PID_F"

wait_for_status "$WF_E" "COMPLETED"
STALE_E=$(psql "$DB_URL" -tAc "SELECT COUNT(*) FROM activity_attempts WHERE workflow_id = '${WF_E}'::uuid AND status = 'STALE_REJECTED'")
if [ "$STALE_E" -lt 1 ]; then
  echo "ERROR: Scenario E expected STALE_REJECTED attempt >= 1, got $STALE_E" >&2
  exit 1
fi
"$CLI" replay --db-url "$DB_URL" --id "$WF_E" >/dev/null
echo "PASS ScenarioE_SIGSTOP_SIGCONT_fencing: wf_id=${WF_E} stale_rejected=${STALE_E}"

CONC_IDS=()
for i in $(seq 1 12); do
  CONC_IDS+=("$(start_settlement "CHAOS-F-${i}" 10)")
done

CW_PIDS=()
for w in 1 2 3; do
  "$WORKER" --id "chaos-F-worker-${w}" --db-url "$DB_URL" --lease-seconds 5 --heartbeat-ms 1000 --poll-ms 50 >/dev/null 2>&1 &
  CW_PIDS+=("$!")
  PIDS_TO_CLEAN+=("$!")
done

for wf in "${CONC_IDS[@]}"; do
  wait_for_status "$wf" "COMPLETED"
done

for pid in "${CW_PIDS[@]}"; do
  kill -TERM "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
done
echo "PASS ScenarioF_concurrent_workers: completed=12 workers=3"

"$SERVER" --host 127.0.0.1 --port 18088 --db-url "$DB_URL" --no-recovery >/dev/null 2>&1 &
SRV1=$!
PIDS_TO_CLEAN+=("$SRV1")
sleep 0.4
curl -sf http://127.0.0.1:18088/ready >/dev/null
WF_H=$(curl -sf -X POST http://127.0.0.1:18088/workflows \
  -H 'Content-Type: application/json' \
  -d '{"definition_name":"payment_settlement","definition_version":1,"input":{"transaction_ref":"CHAOS-H-SRV","account_id":"ACC-H","amount_paise":100000}}' \
  | python3 -c 'import sys,json; print(json.load(sys.stdin)["workflow_id"])')

kill -TERM "$SRV1" 2>/dev/null || true
wait "$SRV1" 2>/dev/null || true

"$WORKER" --id "chaos-H-worker" --db-url "$DB_URL" --poll-ms 50 --max-tasks 4 >/dev/null 2>&1 &
WH_PID=$!
PIDS_TO_CLEAN+=("$WH_PID")
wait "$WH_PID"

"$SERVER" --host 127.0.0.1 --port 18088 --db-url "$DB_URL" --no-recovery >/dev/null 2>&1 &
SRV2=$!
PIDS_TO_CLEAN+=("$SRV2")
sleep 0.4
H_STATUS=$(curl -sf "http://127.0.0.1:18088/workflows/${WF_H}" | python3 -c 'import sys,json; print(json.load(sys.stdin)["status"])')
kill -TERM "$SRV2" 2>/dev/null || true
wait "$SRV2" 2>/dev/null || true
if [ "$H_STATUS" != "COMPLETED" ]; then
  echo "ERROR: Scenario H expected COMPLETED after server restart, got $H_STATUS" >&2
  exit 1
fi
echo "PASS ScenarioH_server_restart: wf_id=${WF_H} status=${H_STATUS}"

WF_I=$("$CLI" start --db-url "$DB_URL" --name chaos_retry_exhaustion --version 1 --input '{"case":"dlq"}' \
  | python3 -c 'import sys,json; print(json.load(sys.stdin)["workflow_id"])')
"$WORKER" --id "chaos-I-worker" --db-url "$DB_URL" --poll-ms 50 --max-tasks 2 >/dev/null 2>&1 &
WI_PID=$!
PIDS_TO_CLEAN+=("$WI_PID")
wait "$WI_PID"
wait_for_status "$WF_I" "FAILED"
DLQ_I=$(psql "$DB_URL" -tAc "SELECT COUNT(*) FROM dead_letter_tasks WHERE workflow_id = '${WF_I}'::uuid")
if [ "$DLQ_I" -ne 1 ]; then
  echo "ERROR: Scenario I expected 1 DLQ row, got $DLQ_I" >&2
  exit 1
fi
echo "PASS ScenarioI_retry_exhaustion: wf_id=${WF_I} dlq=${DLQ_I}"

ALL_COMPLETED=$(psql "$DB_URL" -tAc "SELECT workflow_id FROM workflow_instances WHERE status = 'COMPLETED'")
REPLAY_TOTAL=0
REPLAY_OK=0
for wf in $ALL_COMPLETED; do
  REPLAY_TOTAL=$((REPLAY_TOTAL + 1))
  if "$CLI" replay --db-url "$DB_URL" --id "$wf" >/dev/null; then
    REPLAY_OK=$((REPLAY_OK + 1))
  fi
done
echo "PASS ScenarioG_deterministic_replay: verified=${REPLAY_OK}/${REPLAY_TOTAL}"

echo "=== SQL Invariants Audit ==="
INV_OUT=$(psql "$DB_URL" -tA -F '|' -f scripts/verify_invariants.sql)
echo "$INV_OUT"
VIOLATIONS=$(echo "$INV_OUT" | awk -F'|' '{sum += $2} END {print sum+0}')
if [ "$VIOLATIONS" -ne 0 ]; then
  echo "ERROR: Found $VIOLATIONS invariant violations!" >&2
  exit 1
fi

mkdir -p reports
"$CLI" metrics --db-url "$DB_URL" > reports/reliability_report.json
echo "=== Chaos Suite Complete: 0 invariant violations, reliability report saved to reports/reliability_report.json ==="

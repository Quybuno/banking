#!/usr/bin/env bash
# Chạy toàn bộ đợt đo benchmark theo quy mô đã chốt (ADR-0019 & docs/benchmark-method.md):
# - E1: 10.000, 30.000, và 100.000 (chạy E1 100.000 CUỐI CÙNG)
# - E2–E8: 10.000 giao dịch
# - Hỗ trợ dừng rồi chạy tiếp (.done), mỗi bước có timeout riêng, một bước lỗi không dừng cả đợt.
set -uo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

PROFILE="${N06_BENCH_PROFILE:-benchmark}"
REPS="${N06_BENCH_REPS:-3}"
WARMUP="${N06_BENCH_WARMUP:-1}"
STEP_TIMEOUT="${N06_BENCH_TIMEOUT_SECONDS:-7200}"
STATE_DIR="${N06_BENCH_STATE_DIR:-$REPO_ROOT/reports/benchmark/.state}"
mkdir -p "$STATE_DIR"

# Tránh lỗi WSL2 interop timeout khi gọi powershell.exe đọc registry (UtilAcceptVsock 110)
if [[ -z "${N06__LIMITS__DISK_PROBE_PATH:-}" ]]; then
  for vhdx in /mnt/*/WSL/*/ext4.vhdx; do
    if [[ -e "$vhdx" ]]; then
      export N06__LIMITS__DISK_PROBE_PATH="$(echo "$vhdx" | cut -d/ -f1-3)"
      break
    fi
  done
fi

# Danh sách bước: "<step_id>|<experiment>|<extra_flags>"
STEPS=(
  "E1_10k_30k|E1|--levels 10000 30000"
  "E2|E2|--tx-count 10000"
  "E3|E3|--tx-count 10000"
  "E4|E4|--tx-count 10000"
  "E5|E5|--tx-count 10000"
  "E6|E6|--tx-count 10000"
  "E7|E7|--tx-count 10000"
  "E8|E8|--tx-count 10000"
  "E1_100k|E1|--levels 100000"
)

if [[ "${1:-}" == "--smoke" ]]; then
  REPS=1
  WARMUP=0
  STEPS=(
    "E1_smoke|E1|--levels 1000"
    "E2_smoke|E2|--tx-count 1000"
    "E3_smoke|E3|--tx-count 1000"
    "E4_smoke|E4|--tx-count 1000"
    "E5_smoke|E5|--tx-count 1000"
    "E6_smoke|E6|--tx-count 1000"
    "E7_smoke|E7|--tx-count 1000"
    "E8_smoke|E8|--tx-count 1000"
  )
fi

# ADR-0007 B2.1: đo khi Metabase và Airflow đã tắt.
docker compose --profile bi --profile orchestration --profile kafka-ui stop >/dev/null 2>&1 || true

# Event log của một lần process-day nặng hàng trăm MB; nén sau mỗi bước để cả đợt không đầy đĩa.
EVENT_LOG_DIR="$REPO_ROOT/data/spark-events"
compress_event_logs() {
  [[ -d "$EVENT_LOG_DIR" ]] || return 0
  find "$EVENT_LOG_DIR" -maxdepth 1 -type f -name 'local-*' ! -name '*.gz' ! -name '*.inprogress' \
    -exec gzip -qf {} + || echo "[run_benchmarks] CẢNH BÁO: không nén được event log"
}

failures=0
for entry in "${STEPS[@]}"; do
  IFS="|" read -r step_id exp extra_flags <<< "$entry"
  done_marker="$STATE_DIR/${step_id}.done"
  if [[ -f "$done_marker" ]]; then
    echo "[run_benchmarks] Bỏ qua $step_id (đã có $done_marker)"
    continue
  fi

  out_dir="$REPO_ROOT/reports/benchmark/${step_id}"
  compress_event_logs
  echo "[run_benchmarks] Bắt đầu $step_id ($exp $extra_flags) -> $out_dir (timeout=${STEP_TIMEOUT}s)"
  # shellcheck disable=SC2086
  if timeout "$STEP_TIMEOUT" uv run --extra benchmark n06 benchmark \
    --experiment "$exp" \
    --profile "$PROFILE" \
    --repetitions "$REPS" \
    --warmup "$WARMUP" \
    $extra_flags \
    --output-dir "$out_dir" \
    --allow-dirty < /dev/null; then
    date -u +"%Y-%m-%dT%H:%M:%SZ" > "$done_marker"
    echo "[run_benchmarks] Hoàn tất $step_id"
  else
    rc=$?
    echo "[run_benchmarks] LỖI $step_id (exit=$rc) — bỏ qua để chạy tiếp bước kế"
    failures=$((failures + 1))
  fi
done

compress_event_logs
echo "[run_benchmarks] Kết thúc đợt đo (failures=$failures)"
exit 0

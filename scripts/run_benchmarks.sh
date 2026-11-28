#!/usr/bin/env bash
# Chạy toàn bộ ma trận benchmark E1–E8 theo thứ tự, hỗ trợ dừng rồi chạy tiếp (ADR-0007).
# Kết quả lưu vào reports/benchmark/<exp>_<tag>/; trạng thái hoàn tất lưu ở .done để bỏ qua khi resume.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

PROFILE="${N06_BENCH_PROFILE:-benchmark}"
REPS="${N06_BENCH_REPS:-3}"
WARMUP="${N06_BENCH_WARMUP:-1}"
TX_COUNT="${N06_BENCH_TX_COUNT:-}"
STATE_DIR="${N06_BENCH_STATE_DIR:-$REPO_ROOT/reports/benchmark/.state}"
mkdir -p "$STATE_DIR"

EXTRA_ARGS=()
if [[ "${1:-}" == "--smoke" ]]; then
  REPS=1
  WARMUP=0
  TX_COUNT="${TX_COUNT:-1000}"
fi

EXPERIMENTS=(E1 E2 E3 E4 E5 E6 E7 E8)

for exp in "${EXPERIMENTS[@]}"; do
  done_marker="$STATE_DIR/${exp}.done"
  if [[ -f "$done_marker" ]]; then
    echo "[run_benchmarks] Bỏ qua $exp (đã có $done_marker)"
    continue
  fi

  out_dir="$REPO_ROOT/reports/benchmark/${exp}_latest"
  cmd=(
    uv run --extra benchmark n06 benchmark
    --experiment "$exp"
    --profile "$PROFILE"
    --repetitions "$REPS"
    --warmup "$WARMUP"
    --output-dir "$out_dir"
    --allow-dirty
  )
  if [[ -n "$TX_COUNT" ]]; then
    if [[ "$exp" == "E1" ]]; then
      cmd+=(--level "$TX_COUNT")
    else
      cmd+=(--tx-count "$TX_COUNT")
    fi
  fi

  echo "[run_benchmarks] Bắt đầu $exp -> $out_dir"
  "${cmd[@]}"
  date -u +"%Y-%m-%dT%H:%M:%SZ" > "$done_marker"
  echo "[run_benchmarks] Hoàn tất $exp"
done

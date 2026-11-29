# ADR-0019: Ngưỡng phát hiện nhiễu swap (`swap_delta_mb > 64`) trên WSL2

- Trạng thái: Accepted
- Người viết: C (agent thực hiện T52/T63–T65)
- Người duyệt: giám sát theo ủy quyền chủ repo (2026-11-29)
- Ngày: 2026-11-29
- Mục đặc tả liên quan (`docs/spec.md`): Phần I mục 14.1 (S614), `docs/adr/0007-do-benchmark.md` (B2, B6, Q9)

## Bối cảnh

Trong lần chạy thử `n06 benchmark --experiment E1 --level 1000 --repeat 1 --warmup 0`, cả 3 lần đo (`r1`, `m1`, `m2`) đều hoàn tất sạch (`status = "ok"`, `correctness_ok = true`, `MATCHED = 1000/1000`), nhưng **cả 3 lần đều bị loại** (`counted = false`, `exclusion_reason = "noise"`).

- **Luật đã loại lần đo:** hàm `evaluate_run_counting` tại `src/n06/observability/results.py` (dòng 189–190), hiện thực `docs/adr/0007-do-benchmark.md` Q9:
  > `if swap_peak_mb > 0: return False, "noise"`
- **Nguyên nhân thực tế trên máy WSL2:** máy chủ WSL2 (`memory=9GB`, `swap=4GB`) đã có sẵn ~2.7–3.2 GB swap cũ do các tiến trình nền (IDE/browser/phiên khác) giữ trước khi `n06 benchmark` bắt đầu. Vì `sampler.py` đo tổng swap đang dùng của cả host (`swap_peak_mb`), điều kiện `swap_peak_mb > 0` luôn đúng kể cả khi bản thân lần đo không hề phát sinh swap mới.

## Cách giải phóng RAM / swap ngay (không cần đổi luật)

1. Tắt toàn bộ container ngoài `core` (`docker compose --profile bi --profile orchestration stop`) và đóng IDE/trình duyệt/phiên agent khác.
2. Làm sạch swap cũ của WSL2 trước phiên đo chính thức: `sudo swapoff -a && sudo swapon -a` (sau khi `available` RAM đủ lớn).
3. Chạy đợt đo dài khi máy rảnh hoàn toàn (ADR-0007 B2.1).

## Quyết định đã chốt (Accepted)

Thay điều kiện tuyệt đối `swap_peak_mb > 0` bằng **mức tăng swap trong chính lần đo**:
`swap_peak_mb - swap_start_mb > benchmark.noise_max_swap_delta_mb` (mặc định `64` MiB).
Vẫn ghi đầy đủ cả `swap_peak_mb` (`runs.csv`/`runs.json`) và `swap_start_mb`, `swap_delta_mb` (`metrics.csv`), và giữ nguyên ngưỡng `ram_available_start_mb < driver_memory_mb + noise_overhead_mb`.

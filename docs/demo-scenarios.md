# Kịch bản Demo cho Giảng viên — N06

Tài liệu hướng dẫn 5 kịch bản demo cốt lõi bám sát `docs/spec.md` Phần I mục 12 & 15.

> **Lưu ý chung:**
> - Giả định đã hoàn tất khởi tạo môi trường (`uv sync --extra dev`, `n06 init-local --profile demo`, `docker compose --profile core up -d --wait`, `n06 init-local --profile demo --require-buckets`, `n06 doctor --profile demo`).
> - Khi chạy `n06 publish` từ máy host tới Kafka trong Docker, dùng `--profile default` (hoặc `--profile demo`) kèm `N06__KAFKA__BOOTSTRAP_SERVERS=localhost:${N06_KAFKA_HOST_PORT:-19092}` (hoặc truyền tường minh `--topic n06.banking.events.v1` khi dùng `--profile test`) để **cùng topic `n06.banking.events.v1`** với `n06 stream`.
> - Khi chạy `n06 ingest-statements` từ máy host tới MinIO trong Docker, truyền `N06__OBJECT_STORE__ENDPOINT=http://localhost:${N06_MINIO_API_HOST_PORT:-19000}` để trỏ đúng cổng MinIO trên host.

## Kịch bản 1: Chạy sạch — Mọi khóa đều `MATCHED`
1. Sinh dữ liệu sạch từ `contracts/N06_INPUT_CONTRACT_V1/config/generator.demo-clean.json`:
   ```bash
   n06 generate --generator-config contracts/N06_INPUT_CONTRACT_V1/config/generator.demo-clean.json --out data/demo-clean
   ```
2. Đẩy sự kiện lên Kafka (đúng topic `n06.banking.events.v1`), ingest Raw/Bronze và chờ đủ dòng:
   ```bash
   N06__KAFKA__BOOTSTRAP_SERVERS=localhost:19092 \
     n06 publish --profile default --source-dir data/demo-clean/source --allow-non-empty-topic
   n06 stream --profile default --available-now
   n06 wait-ingestion --profile default --dataset-id n06-demo-clean --source-dir data/demo-clean/source
   ```
3. Nạp sao kê + `control_report.json` từ host và chạy `process-day` → `load-mart` (hoặc `n06 backfill`):
   ```bash
   N06__OBJECT_STORE__ENDPOINT=http://localhost:19000 \
     n06 ingest-statements --profile default --source-dir data/demo-clean/source \
       --dataset-id n06-demo-clean --as-of-time 2026-01-05T00:00:00Z
   n06 process-day --profile default --dataset-id n06-demo-clean --as-of-time 2026-01-05T00:00:00Z
   n06 load-mart --profile default --dataset-id n06-demo-clean --from-date 2026-01-01 --to-date 2026-01-03
   ```
4. **Kỳ vọng:** `N06_PROCESS_DAY_RESULT` báo 100% khóa ở trạng thái `MATCHED`, `quarantine_records = 0`, `key_conflicts = 0`.

## Kịch bản 2: `demo-faults` — Hiện đủ 8 trạng thái đối soát
1. Sinh dữ liệu từ `contracts/N06_INPUT_CONTRACT_V1/config/generator.demo-faults.json`:
   ```bash
   n06 generate --generator-config contracts/N06_INPUT_CONTRACT_V1/config/generator.demo-faults.json --out data/demo-faults
   ```
2. Đẩy sự kiện, chạy streaming và nạp sao kê:
   ```bash
   N06__KAFKA__BOOTSTRAP_SERVERS=localhost:19092 \
     n06 publish --profile demo --source-dir data/demo-faults/source --allow-non-empty-topic
   n06 stream --profile demo --available-now
   n06 wait-ingestion --profile demo --dataset-id n06-demo-faults --source-dir data/demo-faults/source
   N06__OBJECT_STORE__ENDPOINT=http://localhost:19000 \
     n06 ingest-statements --profile demo --source-dir data/demo-faults/source \
       --dataset-id n06-demo-faults --as-of-time 2026-01-02T12:00:00Z
   ```
3. Mốc **T1** (`2026-01-02T12:00:00Z`, chưa ngày nào quá hạn):
   ```bash
   n06 process-day --profile demo --dataset-id n06-demo-faults --as-of-time 2026-01-02T12:00:00Z
   ```
   Kỳ vọng: khóa thiếu một phía là `PENDING`; chưa có `MISSING_*`.
4. Mốc **T2** (`2026-01-02T18:00:00Z`, ngày 01/01 vừa quá hạn, ngày sau còn trong hạn):
   ```bash
   N06__OBJECT_STORE__ENDPOINT=http://localhost:19000 \
     n06 ingest-statements --profile demo --source-dir data/demo-faults/source \
       --dataset-id n06-demo-faults --as-of-time 2026-01-02T18:00:00Z
   n06 process-day --profile demo --dataset-id n06-demo-faults --as-of-time 2026-01-02T18:00:00Z
   n06 load-mart --profile demo --dataset-id n06-demo-faults
   ```
5. **Kỳ vọng:** `sql/dashboard_queries/04_reconciliation_status_breakdown.sql` hiển thị đủ 8 trạng thái (`MATCHED`, `PENDING`, `MISSING_EXTERNAL`, `MISSING_INTERNAL`, `AMOUNT_MISMATCH`, `CURRENCY_MISMATCH`, `STATUS_MISMATCH`, `DUPLICATE_OR_CONFLICT`).

## Kịch bản 3: Negative suite vào Quarantine (kiểm tra cột `error_code`)
- Dùng dữ liệu chứa bản ghi lỗi từ `contracts/N06_INPUT_CONTRACT_V1/fixtures/negative/` (JSON hỏng, tiền âm, thiếu trường bắt buộc, bút toán mất cân bằng) hoặc tiêm bản ghi lỗi vào luồng ingest với ngưỡng `[quality]` cho phép cách ly (`N06__QUALITY__MAX_QUARANTINE_RATE_BPS=10000`, `N06__QUALITY__REQUIRE_CONTROL_REPORT=false`):
  ```bash
  N06__QUALITY__MAX_QUARANTINE_RATE_BPS=10000 N06__QUALITY__REQUIRE_CONTROL_REPORT=false \
    n06 process-day --profile demo --dataset-id <negative-dataset-id> --as-of-time 2026-01-05T00:00:00Z
  ```
- **Kỳ vọng:** `N06_PROCESS_DAY_RESULT` báo `quarantine_records > 0`; đọc bảng `quarantine/records` trên MinIO thấy các bản ghi bị loại kèm cột **`error_code`** (`INVALID_JSON`, `NEGATIVE_OR_ZERO_AMOUNT`, `MISSING_REQUIRED_FIELD`, `LEDGER_UNBALANCED`, ...) và không lọt vào `silver/transactions`.

## Kịch bản 4: Cổng chất lượng chặn publish (`QUALITY_GATE_BLOCKED`)
- `demo-faults` hợp lệ theo `control_report.json` nên không tự bị chặn. Để minh họa cổng chất lượng chặn thật, tạo một bản sao dataset sạch rồi **sửa lệch tổng tiền trong `control_report.json`** (cập nhật lại `sha256` trong `source/manifests/` để qua bước `ingest-statements`), sau đó chạy:
  ```bash
  N06__OBJECT_STORE__ENDPOINT=http://localhost:19000 \
    n06 ingest-statements --profile demo --source-dir data/demo-tampered/source \
      --dataset-id <tampered-dataset-id> --as-of-time 2026-01-05T00:00:00Z
  n06 process-day --profile demo --dataset-id <tampered-dataset-id> --as-of-time 2026-01-05T00:00:00Z
  ```
- **Kỳ vọng:** `process-day` ghi `quality_metrics` vào `n06_control`, in `N06_PROCESS_DAY_ERROR={"code": "QUALITY_GATE_BLOCKED", ...}` (do chênh lệch `control_report` không giải thích được bằng bản ghi bị loại), thoát mã `14`, và **không** cập nhật `current_snapshot`.

## Kịch bản 5: Đến muộn qua ba mốc `as_of_time`
Tiếp ngay sau kịch bản 2, trên cùng dataset `n06-demo-faults` (đã có T1 và T2).

1. Mốc **T3** (`2026-01-05T00:00:00Z`): nạp nốt sao kê đến muộn rồi chạy lại.
   ```bash
   N06__OBJECT_STORE__ENDPOINT=http://localhost:19000 \
     n06 ingest-statements --profile demo --source-dir data/demo-faults/source \
       --dataset-id n06-demo-faults --as-of-time 2026-01-05T00:00:00Z
   n06 process-day --profile demo --dataset-id n06-demo-faults --as-of-time 2026-01-05T00:00:00Z
   n06 load-mart --profile demo --dataset-id n06-demo-faults
   ```
   **Kỳ vọng:** không còn `PENDING`; khóa có sao kê đến sau hạn chuyển từ `MISSING_EXTERNAL` sang `MATCHED`,
   giữ `first_seen_at` và có `resolved_at`; tổng số match key không tăng sai.
2. Chạy lại một mốc cũ bị từ chối, kết quả đang công bố giữ nguyên (ADR-0006 Q12):
   ```bash
   n06 process-day --profile demo --dataset-id n06-demo-faults --as-of-time 2026-01-02T12:00:00Z
   ```
   **Kỳ vọng:** thoát mã `18`, mã lỗi `EARLIER_AS_OF_TIME`.

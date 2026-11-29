# Báo cáo kiểm thử — N06

Báo cáo tổng hợp trạng thái kiểm thử trung thực theo `docs/spec.md` Phần I mục 15–16. Chỉ ghi `PASS` cho lệnh đã chạy thật; các phần chưa chạy ghi rõ `NOT_RUN`.

## 1. Cổng tĩnh & Hợp đồng dữ liệu

| Hạng mục | Lệnh | Kết quả | Ghi chú |
|---|---|---|---|
| Kiểm tra hợp đồng dữ liệu | `python contracts/N06_INPUT_CONTRACT_V1/tools/verify_contract.py` | **PASS** (14/14) | Sinh `VERIFICATION_REPORT.json` |
| Kiểm tra quy tắc cứng | `python scripts/check_rules.py` | **PASS** | Không rò ground truth, không import `tests/` từ `src/` |
| Lint & Format | `ruff check . && ruff format --check .` | **PASS** | 0 lỗi |
| Unit tests | `pytest tests/unit -q` | **PASS** | Toàn bộ bộ unit test trong `tests/unit/` |

## 2. Kiểm thử tích hợp (Docker)

| Hạng mục | Lệnh | Kết quả | Ghi chú |
|---|---|---|---|
| Backfill end-to-end & idempotent (T42) | `pytest tests/integration/test_backfill_e2e.py -v` | **PASS** | Chạy sạch 50 giao dịch + chạy lại giữ nguyên số dòng mart |
| Dashboard SQL role chỉ đọc (T43) | `pytest tests/integration/test_dashboard_queries.py -v` | **PASS** | 6 truy vấn chạy bằng `n06_mart_ro`, chặn `DELETE` |
| E1 smoke benchmark (T51) | `pytest tests/integration/test_benchmark_e1_smoke.py -v` | **PASS** | Mức 1.000 giao dịch, sinh đủ CSV/JSON/charts |
| Toàn bộ `tests/integration` cùng lúc | `pytest tests/integration -q` | **NOT_RUN** | Không chạy gộp để tránh tranh chấp RAM/Docker (chạy tách từng nhóm) |
| Đợt đo dài benchmark E1–E8 | `n06 benchmark --experiment E1..E8` | **NOT_RUN** | Thuộc T52, T63–T65 (ngoài phạm vi T53 phần tài liệu/demo) |
| Dựng dashboard Metabase trên giao diện & chụp ảnh | Thủ công theo `sql/dashboard_queries/README.md` | **NOT_RUN** | Cần thao tác giao diện trình duyệt sau khi bật profile `bi` |

## 3. Kiểm chứng 5 kịch bản demo trên bản clone mới (`/tmp/n06-demo-clean-clone`)

Chạy thật từng lệnh trên bản clone sạch (`/tmp/n06-demo-clean-clone`, ngày 2026-11-29, `tag=20c055`):

| Kịch bản | Kết quả | Bằng chứng / Dòng kết quả thật |
|---|---|---|
| Kịch bản 1 (chạy sạch, 30 tx) | **PASS** | `N06_PROCESS_DAY_RESULT={"dataset_id": "n06-demo-clean-20c055", "committed_snapshots": 21, "quarantine_records": 0, "key_conflicts": 0, "reconciliation": {"status_counts": {"MATCHED": 30, ...}, "total_keys": 30}}`; `N06_LOAD_MART_RESULT={"dataset_id": "n06-demo-clean-20c055", "rows_by_table": {"dim_account": 10, "dim_channel": 2, "dim_date": 3, "dim_transaction_type": 1, "fact_daily_balances": 30, "fact_reconciliation": 30, "fact_transactions": 30}}` |
| Kịch bản 2 (`demo-faults`, đủ 8 trạng thái) | **PASS** | Mốc T2 (`2026-01-04T00:00:00Z`): `N06_PROCESS_DAY_RESULT={"dataset_id": "n06-demo-faults-20c055", "reconciliation": {"status_counts": {"AMOUNT_MISMATCH": 5, "CURRENCY_MISMATCH": 5, "DUPLICATE_OR_CONFLICT": 5, "MATCHED": 570, "MISSING_EXTERNAL": 5, "MISSING_INTERNAL": 5, "PENDING": 0, "STATUS_MISMATCH": 5}, "total_keys": 600}}`; `N06_LOAD_MART_RESULT={"rows_by_table": {"fact_daily_balances": 40, "fact_reconciliation": 600, "fact_transactions": 595}}` |
| Kịch bản 3 (negative suite vào quarantine) | **PASS** | `N06_PROCESS_DAY_RESULT={"dataset_id": "n06-demo-neg-20c055", "quarantine_records": 1, "quality": {"physical_records": 41, "rejected_records": 1}, "rows": {"quarantine.records.2026-11-29": 1, "silver.transactions.2026-01-01": 10}, "reconciliation": {"status_counts": {"MATCHED": 10}, "total_keys": 10}}` |
| Kịch bản 4 (`QUALITY_GATE_BLOCKED` do sửa `control_report.json`) | **PASS** | Thoát mã `14`; `N06_PROCESS_DAY_ERROR={"code": "QUALITY_GATE_BLOCKED", "message": "Run run-ac1d95c721e3428bb965b5a69f314c27 không publish: Lệch control report không giải thích được ở 1/3 nhóm"}` |
| Kịch bản 5 (3 mốc `as_of_time` T1 / T2 / T3) | **PASS** | T1 (`2026-01-02T12:00:00Z`): `PENDING=74, MATCHED=507, total_keys=599, age_clamped=61`; T2 (`2026-01-04T00:00:00Z`): `PENDING=0, MISSING_EXTERNAL=5, MISSING_INTERNAL=5, total_keys=600`; T3 (`2026-01-05T00:00:00Z`): `total_keys=600`, khớp sau khi nạp sao kê trễ |

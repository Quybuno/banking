# sql/dashboard_queries/

**Mục đích:** Truy vấn SQL không tham số cho từng câu hỏi/biểu đồ Metabase (TASK T43, ADR-0013).

**Người sở hữu:** C (Quý)

**Đặc tả liên quan (`docs/spec.md`):** Phần I mục 9; `docs/adr/0013-metabase-airflow.md`; `docs/adr/0005-schema-gold-va-mart.md`; `docs/adr/0014-cong-chat-luong-va-control-report.md`.

**Quy tắc:**
- Mỗi file một truy vấn SQL thuần PostgreSQL (riêng `07_discrepancy_drilldown.sql` dùng biến lọc tùy chọn `[[...]]` của Metabase).
- Kết nối database `n06_mart` bằng role chỉ đọc `n06_mart_ro` (ADR-0013), và database `n06_control` bằng role chỉ đọc `n06_control_ro` chỉ `SELECT` bảng `quality_metrics` (ADR-0017 Phương án A).
- **Không tự động provision dashboard** (provision qua API là P2); các bước bên dưới là **tái lập thủ công**.

## Danh sách truy vấn

| File | Tiêu đề Metabase | Loại biểu đồ | Nguồn / Ghi chú |
|---|---|---|---|
| `01_transactions_by_day_channel.sql` | Số giao dịch theo ngày và kênh | Stacked Bar Chart | `n06_mart` (`fact_transactions` + `dim_channel`) |
| `02_amount_by_currency_status.sql` | Tổng tiền giao dịch theo loại tiền và trạng thái | Table / Bar Chart | `n06_mart`, số nguyên `amount_minor` (không float) |
| `03_daily_closing_balances.sql` | Số dư cuối ngày theo ngày và loại tiền | Line Chart / Table | `n06_mart` (`fact_daily_balances`) |
| `04_reconciliation_status_breakdown.sql` | Số lượng và tỷ lệ 8 trạng thái đối soát | Bar Chart / Table | `n06_mart`, mẫu số = tổng match key; `PENDING` tách riêng |
| `05_discrepancy_age_buckets.sql` | Tuổi sai lệch chưa xử lý theo trạng thái và khoảng tuổi | Pivot / Stacked Bar | `n06_mart`, nhóm theo `discrepancy_age_seconds` |
| `06_pipeline_freshness.sql` | Độ tươi pipeline (Freshness) | Table | `n06_mart` (`source_watermark_at` và `mart_published_at`) |
| `07_discrepancy_drilldown.sql` | Drill-down chi tiết một sai lệch đối soát | Table (có biến lọc) | `n06_mart`, truy vết giao dịch, 2 role `dim_account` và `source_pointers` |
| `08_quality_metrics.sql` | Chỉ số chất lượng và control totals theo run | Table | `n06_control` (`quality_metrics` qua `n06_control_ro`, gồm run `FAIL`/`QUALITY_GATE_BLOCKED`) |

## Hướng dẫn tái lập thủ công trên Metabase (`v0.64.9`)

> Lưu ý RAM (ADR-0013 mục 4): không bật `bi` cùng lúc với `orchestration` hoặc Spark nặng. Dừng `metabase` trước khi chạy benchmark (`docker compose --profile bi stop`).

1. **Đặt mật khẩu cho hai role chỉ đọc `n06_mart_ro` và `n06_control_ro`** (sau khi đã chạy migration mart và control):
   ```bash
   docker compose exec -T postgres psql -U "${N06_POSTGRES_SUPERUSER:-n06_admin}" -d "${N06_POSTGRES_MART_DB:-n06_mart}" \
     -c "ALTER ROLE n06_mart_ro PASSWORD '${N06_POSTGRES_MART_RO_PASSWORD}';"
   docker compose exec -T postgres psql -U "${N06_POSTGRES_SUPERUSER:-n06_admin}" -d "${N06_POSTGRES_CONTROL_DB:-n06_control}" \
     -c "ALTER ROLE n06_control_ro PASSWORD '${N06_POSTGRES_CONTROL_RO_PASSWORD}';"
   ```
2. **Khởi động Metabase (profile `bi`)**:
   ```bash
   docker compose --profile core --profile bi up -d --wait
   ```
   Mở `http://localhost:${N06_METABASE_HOST_PORT:-13000}`.
3. **Thiết lập lần đầu (thủ công)**: tạo tài khoản quản trị Metabase, bỏ qua bước thêm dữ liệu mẫu.
4. **Thêm hai kết nối PostgreSQL**:
   - **Kết nối 1 (`n06_mart`)**: **Admin → Databases → Add database → PostgreSQL** → Host `postgres`, Port `5432`, Database `n06_mart`, Username `n06_mart_ro`, Password `${N06_POSTGRES_MART_RO_PASSWORD}` → **Save** → **Sync database schema now**.
   - **Kết nối 2 (`n06_control`)**: **Admin → Databases → Add database → PostgreSQL** → Host `postgres`, Port `5432`, Database `n06_control`, Username `n06_control_ro`, Password `${N06_POSTGRES_CONTROL_RO_PASSWORD}` → **Save** → **Sync database schema now**.
5. **Tạo từng câu hỏi**:
   - **New → SQL query → chọn `n06_mart`** → dán `01_*.sql` .. `07_*.sql` (với `07_discrepancy_drilldown.sql`, giữ nguyên 4 biến lọc Text tùy chọn `dataset_id`, `channel`, `external_reference`, `recon_status`) → **Visualize** → **Save** vào collection `N06`.
   - **New → SQL query → chọn `n06_control`** → dán `08_quality_metrics.sql` → **Visualize** (Table) → **Save** vào collection `N06`.
6. **Tạo dashboard `N06`**:
   - **New → Dashboard**, đặt tên `N06`, thêm cả 8 câu hỏi theo thứ tự `01` → `08`, gắn bộ lọc dashboard vào các biến của `07` nếu cần drill-down theo `external_reference` / `dataset_id`, sắp xếp bố cục và **Save**.
7. **Tắt Metabase sau khi demo/nghiệm thu**:
   ```bash
   docker compose --profile bi stop
   ```

## Trạng thái dựng thật và chụp ảnh (`docs/images/`)

- Đã dựng thật trên Metabase `v0.64.9` (dashboard `N06`, `dashboard_id=2`, 8 card `01`–`08` đều trả `status="completed"` với dữ liệu `n06-demo-faults` và 1 run `QUALITY_GATE_BLOCKED` trên `n06_control` qua `n06_control_ro`).
- **Chưa chụp ảnh tự động vào `docs/images/`** vì môi trường WSL hiện không có trình duyệt headless (`chromium`, `google-chrome`, `playwright`).
- **Cách chụp tay**:
  1. Bật `docker compose --profile core --profile bi up -d --wait` và mở `http://localhost:${N06_METABASE_HOST_PORT:-13000}`.
  2. Đăng nhập, mở dashboard `N06` (collection `N06`), chụp toàn bộ dashboard lưu vào `docs/images/metabase-dashboard-overview.png`.
  3. Mở card `07_discrepancy_drilldown` (lọc 1 `external_reference` lệch, ví dụ `CURRENCY_MISMATCH`), chụp bảng truy vết nguồn lưu vào `docs/images/metabase-drilldown.png`.
  4. Mở card `08_quality_metrics` (hiển thị run `FAIL` / `QUALITY_GATE_BLOCKED`), chụp lưu vào `docs/images/metabase-quality-metrics.png`.
  5. Tắt Metabase: `docker compose --profile bi stop`.

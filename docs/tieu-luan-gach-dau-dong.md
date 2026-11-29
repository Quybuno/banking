# BÁO CÁO TIỂU LUẬN MÔN DỮ LIỆU LỚN — BẢN THẢO

**Đề tài:** Xây dựng pipeline dữ liệu lớn cho giao dịch ngân hàng mô phỏng: thu nhận, xử lý, đối soát và phân tích.

> **Ghi chú cho người viết (xóa trước khi nộp)**
> - Nội dung đối chiếu với mã nguồn và kết quả chạy đến ngày 29/11/2026.
> - `[CHỜ SỐ ĐO]`: điền sau đợt benchmark. Không điền số ước lượng vào chỗ này.
> - `[CHÈN ẢNH: …]`: ảnh chụp từ hệ thống đang chạy, lưu trong `docs/images/`.
> - `[CẦN KIỂM LẠI]`: phần đã làm nhưng chưa chạy xác nhận đầy đủ.

---

## TÓM TẮT

Đề tài xây dựng một đường ống xử lý dữ liệu cho giao dịch ngân hàng **mô phỏng**, tách biệt với hệ thống giao dịch nguồn, phục vụ đối soát giữa dữ liệu nội bộ và sao kê của kênh thanh toán. Giao dịch và bút toán đi vào Apache Kafka, được Spark Structured Streaming ghi xuống MinIO ở hai tầng Raw và Bronze. Sao kê được nạp theo lô tệp. Một job Spark batch làm sạch dữ liệu, kiểm tra chất lượng, đối soát theo tám trạng thái, tính số dư ngày và tạo tầng Gold. Gold được nạp vào kho PostgreSQL và hiển thị trên Metabase. Apache Airflow điều phối theo ngày nghiệp vụ.

Hệ thống chạy trên một máy bằng Docker Compose. Dữ liệu do bộ sinh có seed tạo ra nên tái lập được, gồm các lỗi cài có chủ đích kèm đáp án độc lập để kiểm chứng.

**Từ khóa:** Kafka, Spark, Structured Streaming, MinIO, Parquet, data lakehouse, đối soát, chất lượng dữ liệu, Airflow, Metabase.

---

## CHƯƠNG 1: TỔNG QUAN VÀ CƠ SỞ LÝ THUYẾT

### 1.1. Đặt vấn đề
Hệ thống ngân hàng phát sinh liên tục nhiều loại bản ghi: giao dịch, bút toán sổ cái kép, tài khoản và sao kê từ các kênh thanh toán độc lập. Bài toán đối soát gặp các khó khăn sau:

- Sao kê về theo lô tệp, có độ trễ, có thể đến sau thời điểm chốt (`cutoff`).
- Sự cố mạng hoặc phía gửi làm một sự kiện bị gửi lặp (replay); có bản ghi sai cấu trúc, lệch tiền, lệch tiền tệ, lệch trạng thái, bút toán mất cân bằng.
- Kết quả phải **giải thích được** vì sao hai phía lệch nhau và **truy vết** được từ số trên báo cáo về bản ghi nguồn.
- Chạy lại sau sự cố không được làm mất hay nhân đôi dữ liệu.

### 1.2. Mục tiêu và câu hỏi nghiên cứu
Mục tiêu:

1. Sinh dữ liệu giao dịch, bút toán cân bằng và sao kê độc lập, có seed, quy mô cấu hình được, có lỗi cài chủ đích và đáp án chuẩn.
2. Thu nhận dữ liệu luồng qua Kafka và dữ liệu lô qua tệp sao kê.
3. Xử lý theo các tầng Raw → Bronze → Silver → Gold, kiểm tra chất lượng, đối soát, tính số dư.
4. Cung cấp kho phân tích, dashboard và điều phối theo ngày.
5. Đo ảnh hưởng của phân vùng, định dạng lưu trữ và mức song song đến hiệu năng.

Ba câu hỏi nghiên cứu:

| # | Câu hỏi | Trả lời ở |
|---|---|---|
| (i) | Thiết kế phân vùng và xử lý song song ảnh hưởng thế nào đến thời gian chạy? | Mục 4.2, 4.3 (thí nghiệm E1–E8) |
| (ii) | Pipeline phát hiện và xử lý bản ghi thiếu, lặp, lệch tiền, đến muộn thế nào? | Mục 2.6, 3.3, 4.1 |
| (iii) | Khi lỗi giữa chừng hoặc chạy lại, hệ thống có giữ đúng dữ liệu không? | Mục 3.3, 4.1 (phục hồi) |

### 1.3. Phạm vi và dữ liệu thử nghiệm
- **Nguồn giao dịch mô phỏng:** tài khoản, giao dịch chuyển khoản nội bộ và cặp bút toán `DEBIT`/`CREDIT`. Tiền là số nguyên theo đơn vị nhỏ nhất (`amount_minor`), không dùng số thực.
- **Nguồn đối chiếu:** sao kê của hai kênh mô phỏng `SIM_CHANNEL_A`, `SIM_CHANNEL_B`, giao theo lịch từng tệp.
- **Đáp án:** bộ sinh xuất riêng `ground_truth/`. Pipeline không được đọc đáp án; quy tắc này được một script kiểm tra tự động.
- **Quy mô:** demo 800 và 10.000 giao dịch; đo hiệu năng ở 10.000, 30.000 và 100.000 (giảm so với dự kiến ban đầu 100.000–5.000.000, lý do ở mục 4.3).
- **Ngoài phạm vi:** không xây dựng hệ thống ngân hàng lõi, không kết nối cổng thanh toán thật, không triển khai cụm nhiều máy.

### 1.4. Cơ sở lý thuyết

#### 1.4.1. Đặc trưng dữ liệu lớn trong đề tài
| Đặc trưng | Thể hiện trong hệ thống | Bằng chứng |
|---|---|---|
| Volume | Khối lượng tăng theo số giao dịch; mỗi giao dịch thành công sinh thêm hai bút toán | Thí nghiệm E1 |
| Velocity | Tốc độ phát vào Kafka cấu hình được; xử lý theo micro-batch | Thí nghiệm E2 |
| Variety | Sự kiện JSON qua Kafka, tệp sao kê JSONL, bản ghi hỏng hoặc phiên bản lạ | Quarantine, mục 4.1 |
| Veracity | Hợp đồng dữ liệu, kiểm tra chất lượng, control report, đối soát | Mục 2.4, 2.6, 4.1 |
| Value | Số dư, biến động giao dịch, tuổi sai lệch chưa xử lý | Dashboard, mục 3.4 |

#### 1.4.2. Apache Kafka và xử lý luồng
- Topic, partition, offset, consumer; Kafka chạy chế độ KRaft, không cần ZooKeeper.
- Khóa phân vùng (`transaction_id` hoặc `account_from`) đánh đổi giữa thứ tự theo tài khoản và nguy cơ lệch tải khi có tài khoản "nóng".
- Producer idempotent (`acks=all`); phía đọc xử lý ít nhất một lần, kết hợp ghi đè theo `batch_id` để kết quả không nhân đôi.

#### 1.4.3. Apache Spark và lưu trữ phân tán
- DataFrame, transformation/action, shuffle, job/stage/task, Adaptive Query Execution.
- Structured Streaming với `foreachBatch` và checkpoint.
- Parquet trên object storage (MinIO, giao thức S3A), phân vùng theo `business_date`; vấn đề nhiều tệp nhỏ.

#### 1.4.4. Đối soát và mô hình phân tích
- Đối soát hai phía bằng full outer join theo khóa nghiệp vụ, kiểm soát lực lượng trước khi join để không nhân dòng.
- Số dư: `cuối ngày = đầu ngày + tổng CREDIT − tổng DEBIT`.
- Mô hình hình sao (fact và dimension) với độ hạt xác định để không cộng trùng tiền.

---

## CHƯƠNG 2: PHÂN TÍCH VÀ THIẾT KẾ HỆ THỐNG

### 2.1. Yêu cầu chức năng
1. Sinh dữ liệu và cài lỗi có kiểm soát.
2. Phát sự kiện lên Kafka; ghi Raw và Bronze.
3. Nạp sao kê theo mốc thời gian giả lập `as_of_time`: chỉ nạp tệp đã được giao (`file_available_at <= as_of_time`).
4. Làm sạch, khử trùng lặp, cách ly bản ghi lỗi, đối chiếu tổng kiểm soát.
5. Đối soát tám trạng thái, xử lý dữ liệu đến muộn.
6. Tính số dư ngày; nạp kho phân tích; dashboard.
7. Chạy lại, backfill theo khoảng ngày, điều phối theo ngày nghiệp vụ.
8. Lệnh đo hiệu năng.

### 2.2. Yêu cầu phi chức năng và phép đo
| Yêu cầu | Cách đáp ứng |
|---|---|
| Tái lập | Bộ sinh xác định theo seed; mỗi run lưu danh sách input, hash cấu hình, phiên bản quy tắc và semantic hash |
| Truy vết | `event_id`, `transaction_id`, `run_id`, con trỏ nguồn `topic:partition:offset` hoặc tệp và dòng sao kê |
| Phục hồi | Checkpoint, ghi đè theo `batch_id`, bảng `ingest_batches`, commit một transaction cho cả run |
| Không hardcode | Cấu hình TOML theo profile, ghi đè bằng biến môi trường; bí mật nằm trong `.env`, không đưa vào Git |
| An toàn tài nguyên | `n06 doctor` kiểm tra máy; từ chối sinh dữ liệu khi không đủ đĩa |
| Đo được | Thời gian, thông lượng, độ trễ, CPU/RAM/swap theo thời gian, chỉ số từ Spark event log, dung lượng theo tầng |

### 2.3. Kiến trúc tổng thể

```
n06 generate
   ├─ sự kiện ──► n06 publish ──► Kafka ──► n06 stream (Spark Streaming) ──► MinIO: Raw, Bronze
   └─ sao kê, tài khoản, control report ──► n06 ingest-statements ──► MinIO: statements/
                                                    │
                    n06 process-day (Spark batch) ◄─┘
                    Silver + Quarantine ──► đối soát + số dư ──► Gold
                                                    │
                    n06 load-mart ──► PostgreSQL mart ──► Metabase
Control DB (PostgreSQL): ingest_batches, runs, current_snapshot, quality_metrics
Airflow: điều phối các lệnh n06 theo ngày nghiệp vụ và backfill
```

Mô hình xử lý gần với **ELT**: dữ liệu thô được lưu nguyên trước, sau đó mới biến đổi qua các tầng, nên chạy lại được mà không cần nguồn gửi lại. Sơ đồ chi tiết: `README.md`, `docs/architecture.md`.

### 2.4. Dữ liệu nguồn và hợp đồng sự kiện
Hợp đồng `N06_INPUT_CONTRACT_V1` gồm **9 JSON Schema** (Draft 2020-12) và bộ fixture, kiểm bằng `verify_contract.py` (14 nhóm kiểm tra).

| Thực thể | Trường chính | Độ hạt |
|---|---|---|
| Event envelope | `schema_version`, `event_id`, `event_type`, `dataset_id`, `source_batch_id`, `event_time`, `emitted_at`, `payload` | Một sự kiện |
| Transaction | `transaction_id`, `external_reference`, `channel`, `account_from`, `account_to`, `amount_minor`, `currency`, `status`, `transaction_type`, `event_time`, `business_date` | Một giao dịch |
| Ledger entry | `entry_id`, `transaction_id`, `ledger_account_id`, `side`, `amount_minor`, `currency`, `event_time`, `business_date` | Một vế hạch toán |
| Statement | `statement_record_id`, `external_reference`, `channel`, `amount_minor`, `currency`, `status`, `event_time`, `business_date`, `available_at` | Một dòng sao kê |
| Account | `account_id`, `account_type`, `currency`, `opening_balance_minor`, `opening_business_date` | Một tài khoản |
| Control report | entity, `business_date`, `currency`, status hoặc side, `record_count`, `amount_minor_total` | Một nhóm tổng |

Chỉ giao dịch `SUCCESS` sinh bút toán, đúng hai vế cân bằng. Ngày nghiệp vụ tính theo múi giờ `Asia/Ho_Chi_Minh`; thời gian trong hợp đồng là UTC.

### 2.5. Thiết kế tầng dữ liệu và phân vùng
| Tầng | Nội dung | Phân vùng và đường dẫn |
|---|---|---|
| Raw | Bản ghi Kafka nguyên dạng cùng `topic`, `partition`, `offset`, `kafka_timestamp`, `ingested_at` | `raw/<query>/ingestion_date=…/batch_id=…` |
| Bronze | Sự kiện đã tách trường: giao dịch, bút toán, lỗi phân tích cú pháp | Theo `batch_id` như Raw, tách theo entity |
| Silver | `transactions`, `ledger_entries`, `statements`, `accounts`, `key_conflicts` | `<tầng>/<dataset>/<entity>/run_id=…/business_date=…` |
| Quarantine | Bản ghi bị loại kèm mã lỗi, chi tiết, con trỏ nguồn | Như Silver |
| Gold | `fact_transactions`, `fact_daily_balances`, `fact_reconciliation` | Như Silver |

Object storage không đổi tên thư mục một cách nguyên tử, nên mỗi lần chạy ghi vào thư mục `run_id` mới (bất biến). Sau khi ghi và kiểm tra xong, bảng `current_snapshot` được cập nhật **trong một transaction cho toàn bộ run**. Người đọc chỉ đi theo `current_snapshot`, không quét thư mục.

### 2.6. Quy tắc đối soát và dữ liệu đến muộn
- **Khóa đối soát:** `(dataset_id, channel, external_reference)`. Không đưa tiền tệ vào khóa để lỗi lệch tiền tệ không bị che.
- **Chống nhân dòng:** gom mỗi phía về một dòng cho mỗi khóa trước khi full outer join.
- **Tám trạng thái theo thứ tự ưu tiên:**

| Ưu tiên | Trạng thái | Điều kiện |
|---|---|---|
| 1 | `DUPLICATE_OR_CONFLICT` | Xung đột khóa tại nguồn hoặc nhiều bản ghi độc lập cho một khóa |
| 2 | `CURRENCY_MISMATCH` | Đủ hai phía, lệch tiền tệ |
| 3 | `AMOUNT_MISMATCH` | Đủ hai phía, lệch số tiền (dung sai 0) |
| 4 | `STATUS_MISMATCH` | Đủ hai phía, lệch trạng thái |
| 5 | `MATCHED` | Đủ hai phía, khớp mọi thuộc tính |
| 6 | `PENDING` | Thiếu một phía, chưa đến hạn |
| 7 | `MISSING_EXTERNAL` | Có giao dịch, thiếu sao kê, đã quá hạn |
| 8 | `MISSING_INTERNAL` | Có sao kê, thiếu giao dịch, đã quá hạn |

- **Cutoff:** 00:00 ngày kế tiếp của `business_date` theo giờ Việt Nam, cộng thời gian chờ (mặc định 86.400 giây). `as_of_time >= cutoff` là quá hạn.
- **Tuổi sai lệch:** `discrepancy_age_seconds = as_of_time − anchor_event_time` cho khóa khác `MATCHED`.
- **Đến muộn sau khi đã công bố:** chạy lại sẽ cập nhật trạng thái. `first_seen_at` là mốc đầu tiên khóa bị lệch và không bị đặt lại; `resolved_at` là mốc khóa chuyển sang `MATCHED`. Chạy một mốc cũ hơn kết quả đang công bố bị từ chối (mã thoát 18) trừ khi có cờ cho phép.

### 2.7. Mô hình phân tích và truy vấn
| Bảng | Độ hạt (khóa) |
|---|---|
| `dim_date` | `date_key` |
| `dim_account` | `dataset_id, account_id` |
| `dim_channel` | `channel` |
| `dim_transaction_type` | `transaction_type` |
| `fact_transactions` | `dataset_id, transaction_id` |
| `fact_daily_balances` | `dataset_id, account_id, business_date, currency` |
| `fact_reconciliation` | `dataset_id, channel, external_reference` |

`n06 load-mart` nạp qua bảng staging và thay thế toàn bộ phạm vi ngày **trong một transaction**, nên chạy lại không tăng số dòng, dòng cũ không còn trong kết quả mới bị xóa, và người đọc không thấy dữ liệu dở dang. `fact_transactions` nối `dim_account` theo hai vai trò: tài khoản gửi và tài khoản nhận. Metabase đọc bằng tài khoản chỉ đọc.

---

## CHƯƠNG 3: XÂY DỰNG HỆ THỐNG

### 3.1. Công nghệ và môi trường
| Thành phần | Phiên bản |
|---|---|
| Python | 3.11 (image Spark: 3.11.11) |
| Apache Spark | 3.5.8 (Scala 2.12.18, Hadoop 3.3.4, Java 17) |
| Apache Kafka | 3.7.2, chế độ KRaft |
| MinIO | RELEASE.2024-11-07T00-52-20Z |
| PostgreSQL | 16.6 |
| Metabase | 0.64.9 |
| Apache Airflow | 3.4.0 |
| DuckDB (đối chứng E8) | 1.5.6 |
| Docker | 28.5.1 |

**Máy thử nghiệm:** Windows với WSL2; AMD Ryzen 7 5800HS (16 luồng); WSL2 được cấp khoảng 8,7 GiB RAM và 4 GB swap. Docker Compose chia ba nhóm dịch vụ: lõi (Kafka, MinIO, PostgreSQL, Spark), `bi` (Metabase), `orchestration` (Airflow). Không bật đồng thời cả ba khi chạy Spark vì thiếu RAM. PostgreSQL tách bốn database cho mart, control, Airflow và Metabase. Danh sách phiên bản và checksum: `docs/compatibility-matrix.md`.

### 3.2. Luồng thu nhận
- **Bộ sinh** (`n06 generate`): ID và giá trị ngẫu nhiên xác định bằng SHA-256; phân bố tài khoản đều hoặc lệch (tài khoản nóng); sắp xếp ngoài trên đĩa để không tràn RAM; xuất manifest, control report và đáp án.
- **Producer** (`n06 publish`): `confluent-kafka`, bật idempotence, `acks=all`; khóa theo `transaction_id` hoặc `account_from`; điều chỉnh tốc độ phát; mặc định từ chối topic đã có dữ liệu.
- **Streaming** (`n06 stream`): một query `foreachBatch`. Mỗi micro-batch: ghi đè Raw rồi Bronze theo `batch_id`, sau đó mới ghi một dòng vào `ingest_batches`. Nếu chết giữa chừng, Spark phát lại đúng batch và ghi đè cùng đường dẫn.
- **Chờ nhận đủ** (`n06 wait-ingestion`): đối chiếu số bản ghi đã commit với manifest nguồn.
- **Sao kê** (`n06 ingest-statements`): chỉ tải tệp đã đến lịch giao, kiểm SHA-256, không ghi đè object đã có, ghi biên nhận; tải kèm `accounts.jsonl` và `control_report.json`.

### 3.3. Xử lý và đối soát bằng Spark (`n06 process-day`)
**Các bước:**
1. Đọc đúng các batch đã commit và các sao kê có biên nhận.
2. Kiểm tra hợp lệ; bản ghi lỗi vào quarantine kèm mã lỗi (17 mã lỗi hợp đồng).
3. Gộp bản phát lại; cùng khóa khác nội dung được ghi là xung đột, không chọn ngẫu nhiên.
4. Đối soát tám trạng thái, tính tuổi sai lệch.
5. Tính số dư ngày cho mọi tài khoản, gồm tài khoản không phát sinh; cộng trên kiểu thập phân và kiểm miền số nguyên 64 bit.
6. Kiểm tra chất lượng, rồi commit toàn bộ snapshot của run trong một transaction.

**Cổng chất lượng.** Hệ thống đối chiếu tổng của Silver với control report của nguồn theo từng nhóm; đếm số bản ghi vật lý, duy nhất, phát lại, bị loại theo ngày. Run bị chặn (`QUALITY_GATE_BLOCKED`) khi tỷ lệ bản ghi bị loại hoặc số xung đột vượt ngưỡng, hoặc chênh lệch với control report không giải thích được bằng bản ghi bị loại. Khi bị chặn, số liệu vẫn được lưu và dữ liệu đang công bố giữ nguyên. Ngưỡng mặc định là không chấp nhận lỗi; cấu hình demo cho phép tối đa 1% bản ghi bị loại và 50 xung đột.

**Backfill** (`n06 backfill`): chạy `process-day` rồi `load-mart` theo khoảng ngày; `process-day` lỗi hoặc bị chặn thì không nạp mart.

### 3.4. Kho phân tích và trực quan hóa
Dashboard **N06 Banking Dashboard** trên Metabase gồm tám câu hỏi (SQL trong `sql/dashboard_queries/`):

| # | Nội dung | Dạng |
|---|---|---|
| 1 | Số giao dịch theo ngày và kênh | Cột chồng |
| 2 | Tổng tiền theo tiền tệ và trạng thái | Cột |
| 3 | Số dư cuối ngày và phát sinh | Đường và cột |
| 4 | Số khóa theo tám trạng thái đối soát | Thanh ngang |
| 5 | Tuổi sai lệch theo khoảng tuổi và trạng thái | Cột chồng |
| 6 | Độ mới của pipeline | Bảng |
| 7 | Drill-down một sai lệch tới giao dịch và nguồn | Bảng |
| 8 | Chỉ số chất lượng cảnh báo hoặc chặn publish | Bảng |

Dashboard dựng thủ công theo `sql/dashboard_queries/README.md`. Cấu hình biểu đồ hiện lưu trong Metabase.

Đường tổng số dư ở câu hỏi 3 gần như không đổi vì chuyển khoản nội bộ không làm thay đổi tổng tiền; đây là biểu hiện của tính bảo toàn.

`[CHÈN ẢNH: docs/images/metabase-dashboard-overview.png]`
`[CHÈN ẢNH: docs/images/metabase-drilldown.png]`
`[CHÈN ẢNH: docs/images/metabase-quality-metrics.png]`

### 3.5. Điều phối và giám sát
- **Dòng lệnh `n06`:** `init-local`, `doctor`, `generate`, `publish`, `stream`, `wait-ingestion`, `ingest-statements`, `process-day`, `load-mart`, `backfill`, `validate`, `benchmark`; mã thoát chuẩn hóa (0, 2, 10–18).
- **Airflow:** hai DAG, chạy hằng ngày và backfill theo khoảng ngày, chỉ gọi lệnh `n06` bằng `BashOperator`; chờ đủ dữ liệu bằng `wait-ingestion`; có retry. Spark chạy client mode ngay trong container Airflow, không gắn Docker socket. Cả hai DAG đã chạy thành công ngày 29/11/2026.
- **Giám sát:** bảng `runs` lưu trạng thái, số dòng, phiên bản; `quality_metrics` lưu chỉ số chất lượng.
- **Kiểm chứng độc lập:** bộ tính đáp án nằm trong `tests/harness/`, không dùng mã của pipeline; `n06 validate` đối chiếu kết quả xuất ra với đáp án.

`[CHÈN ẢNH: docs/images/airflow-daily-dag.png]`
`[CHÈN ẢNH: docs/images/airflow-backfill-dag.png]`

---

## CHƯƠNG 4: THỬ NGHIỆM, ĐÁNH GIÁ VÀ KẾT LUẬN

### 4.1. Kiểm thử

#### Kết quả cổng kiểm thử ngày 29/11/2026
| Hạng mục | Kết quả |
|---|---|
| Kiểm tra hợp đồng dữ liệu | 14/14 đạt |
| Quy tắc mã (`check_rules`), lint | Đạt |
| Unit test | 965 đạt |
| Integration test trên Kafka, MinIO, PostgreSQL, Spark thật | 112 test: 106 đạt ở lượt đầu; 6 test lỗi được sửa và chạy lại đạt |
| Smoke test | 2/2 đạt |

Sau lượt này có thêm thay đổi ở phần benchmark và dashboard, được kiểm bằng unit test và CI; bộ integration đầy đủ chưa chạy lại. `[CẦN KIỂM LẠI: chạy cổng cuối trên bản nộp]`

**Một bài học từ kiểm thử:** có lúc mọi unit test đạt nhưng job Spark trong container không khởi chạy được, do import một thư viện chỉ cài ở máy ngoài. Chỉ integration test trên hạ tầng thật phát hiện được. Sau đó nhóm thêm test cấm kiểu import này.

#### Tính đúng đắn trên bộ nghiệm thu cố định
Ba mốc thời gian, mỗi mốc 13 khóa đối soát, so từng khóa trạng thái, số tiền, tiền tệ và tuổi sai lệch:

| Mốc `as_of_time` (UTC) | MATCHED | PENDING | MISSING_EXTERNAL | MISSING_INTERNAL | Lệch khác |
|---|---|---|---|---|---|
| 02/01 04:00 | 5 | 4 | 0 | 0 | 4 |
| 02/01 18:00 | 6 | 0 | 2 | 1 | 4 |
| 03/01 01:00 | 7 | 0 | 1 | 1 | 4 |

Pipeline khớp đáp án ở cả ba mốc; mỗi mốc chạy hai lần cho cùng semantic hash. Số dư cuối ngày khớp bốn giá trị tính tay (93.600; 56.400; 93.850; 56.150) và đầu ngày cộng phát sinh bằng cuối ngày. Tổng kiểm soát khớp 7/7 dòng control report.

#### Dữ liệu lỗi, đến muộn và phục hồi
| Kịch bản | Kết quả |
|---|---|
| Bộ bản ghi lỗi (JSON hỏng, sai giá trị, thiếu vế bút toán, mất cân bằng, xung đột khóa) | Vào quarantine đúng mã lỗi, không lọt vào Silver |
| Dữ liệu lỗi cài sẵn (`demo-faults`, 600 giao dịch) | Từng khóa khớp bộ tính đáp án độc lập ở hai mốc thời gian |
| Control report bị sửa lệch | Run bị chặn, dữ liệu đang công bố giữ nguyên |
| Sao kê đến muộn sau khi đã công bố | Trạng thái cập nhật đúng; `first_seen_at` giữ nguyên; số khóa không tăng sai |
| Tắt streaming giữa lúc ghi và trước khi checkpoint; dừng job batch; chạy lại | Không mất bản ghi đã xác nhận; Gold không nhân đôi |
| Nạp mart hai lần; lỗi giữa chừng khi nạp | Số dòng không đổi; mart cũ giữ nguyên |

#### Một lượt chạy minh họa 10.000 giao dịch
Cấu hình `demo-faults`, mốc `2026-01-02T18:00:00Z`.

- Đầu vào: 28.856 sự kiện Kafka (10.094 sự kiện giao dịch, 18.762 bút toán) và 6.716 dòng sao kê đã đến lịch.
- Sau khử lặp: 9.906 giao dịch. Không bản ghi nào bị loại; control report khớp mọi nhóm (12/12).
- Mart: 9.906 dòng giao dịch, 9.970 khóa đối soát, 300 dòng số dư (100 tài khoản × 3 ngày).

| Trạng thái | Số khóa |
|---|---|
| MATCHED | 6.338 |
| PENDING | 3.303 |
| DUPLICATE_OR_CONFLICT | 64 |
| AMOUNT_MISMATCH | 64 |
| STATUS_MISMATCH | 62 |
| CURRENCY_MISMATCH | 60 |
| MISSING_EXTERNAL | 47 |
| MISSING_INTERNAL | 32 |

`PENDING` nhiều vì tại mốc đánh giá chỉ ngày đầu tiên đã quá hạn.

| Bước | Thời gian (giây) |
|---|---|
| Sinh dữ liệu | 45 |
| Phát lên Kafka | 40 |
| Streaming ghi Raw, Bronze | 71 |
| Chờ nhận đủ | 90 |
| Nạp sao kê | 14 |
| `process-day` | 217 |
| Nạp mart | 43 |

Đây là **một lần chạy**, gồm cả thời gian khởi động từng lệnh, không phải số đo benchmark.

Bộ thứ hai cùng cấu hình, seed 43 (35.648 bản ghi vật lý, 9.905 giao dịch, 9.973 khóa, control report khớp 12/12, không bản ghi bị loại) cũng chạy thành công. `process-day` lần này mất 166 giây so với 217 giây, cho thấy một lần chạy đơn lẻ dao động lớn. Dashboard demo cộng gộp hai bộ này (19.811 giao dịch, 19.943 khóa đối soát) với các đợt demo tích lũy `n06-live-*` chạy thêm bằng `scripts/demo_live.py`: mỗi đợt ghi tiếp vào cùng topic và query streaming, dashboard tự cộng sau khi nạp mart. Đợt đầu 500 giao dịch có 498 khóa đối soát, khớp toàn bộ với bộ tính đáp án độc lập; `process-day` của đợt này mất 236 giây.

### 4.2. Phương pháp đo
Chi tiết: `docs/benchmark-method.md`, ADR-0007 và ADR-0019.

- Mỗi cấu hình: một lần khởi động (không tính) và ba lần đo; báo trung vị và khoảng nhỏ nhất–lớn nhất.
- Chỉ tính lần đo cho kết quả đúng; lần lỗi, sai hoặc nhiễu bị loại và ghi lý do. Lần đo bị coi là nhiễu khi swap tăng quá 64 MB trong lúc đo hoặc RAM trống đầu lần đo không đủ.
- Tắt Metabase và Airflow khi đo.
- Ghi thời gian theo giai đoạn, thông lượng, CPU/RAM/swap theo chuỗi thời gian, shuffle và spill từ Spark event log, dung lượng theo tầng, commit, cấu hình.
- Cấu hình đo: Spark `local[4]`, driver 2 GB, Kafka 6 partition.

| Mã | Biến thay đổi | Mức đo |
|---|---|---|
| E1 | Số giao dịch | 10.000; 30.000; 100.000 |
| E2 | Số partition Kafka 1 / 3 / 6 | 10.000 |
| E3 | Số shuffle partition 8 / 50 / 200 × AQE bật, tắt | 10.000 |
| E4 | JSON và Parquet cùng nội dung | 10.000 |
| E5 | Số core 1 / 2 / 4 | 10.000 |
| E6 | Dữ liệu đều và lệch × khóa Kafka | 10.000 |
| E7 | Ghi Silver có và không repartition theo ngày | 10.000 |
| E8 | Spark và DuckDB trên cùng Parquet Silver | 10.000 |

Số đo đã có của bộ sinh (`docs/measurements/generator-bytes-per-tx.md`):

| Số giao dịch | Dung lượng nguồn và đáp án | Byte/giao dịch | Thời gian | RAM đỉnh |
|---|---|---|---|---|
| 20.000 | 79,6 MB | 3.980,0 | 23,9 s | 61 MB |
| 100.000 | 399,3 MB | 3.992,8 | 118,6 s | 55 MB |

Dung lượng tăng gần tuyến tính; bộ nhớ giữ ổn định nhờ sắp xếp ngoài trên đĩa.

### 4.3. Kết quả và giới hạn

#### Kết quả benchmark
`[CHỜ SỐ ĐO — lấy từ reports/benchmark/ sau đợt đo; mỗi mục gồm bảng, biểu đồ và lời giải thích theo giả thuyết]`

| Thí nghiệm | Giả thuyết cần kiểm chứng | Kết quả | Nhận xét |
|---|---|---|---|
| E1 | Thời gian tăng gần tuyến tính tới khi thiếu bộ nhớ | `[CHỜ SỐ ĐO]` | |
| E2 | Thông lượng tăng theo partition tới khi chạm số core hoặc I/O | `[CHỜ SỐ ĐO]` | |
| E3 | Quá ít partition gây spill, quá nhiều gây overhead; AQE thu hẹp chênh lệch | `[CHỜ SỐ ĐO]` | |
| E4 | Parquet nhỏ hơn và đọc nhanh hơn JSON | `[CHỜ SỐ ĐO]` | |
| E5 | Tăng tốc dưới tuyến tính | `[CHỜ SỐ ĐO]` | |
| E6 | Khóa theo tài khoản gây lệch tải khi có tài khoản nóng | `[CHỜ SỐ ĐO]` | |
| E7 | Repartition làm giảm số tệp nhỏ | `[CHỜ SỐ ĐO]` | |
| E8 | So sánh Spark và DuckDB ở quy mô nhỏ | `[CHỜ SỐ ĐO]` | |

Trả lời câu hỏi (i): `[CHỜ SỐ ĐO]`

#### Trả lời câu hỏi (ii)
Bản ghi sai được phát hiện tại bước làm sạch và đưa vào quarantine kèm mã lỗi và con trỏ nguồn; bản phát lại được gộp và vẫn đếm được; xung đột khóa được giữ làm bằng chứng. Thiếu, lệch và trùng giữa hai phía được phân thành tám trạng thái theo thứ tự xác định. Dữ liệu đến muộn được giữ ở `PENDING` tới hạn, sau đó thành `MISSING_*`, và được sửa khi chạy lại sau khi sao kê tới.

#### Trả lời câu hỏi (iii)
Nhờ checkpoint, ghi đè theo `batch_id`, bảng `ingest_batches`, thư mục bất biến theo run và commit một transaction, các ca tắt tiến trình rồi chạy lại trong phạm vi kiểm thử không làm mất bản ghi đã xác nhận và không nhân đôi Gold. Kết luận chỉ áp dụng cho các ca đã kiểm thử trên một máy; không phải chứng minh exactly-once cho mọi sự cố.

#### Giới hạn
1. **Một máy, bộ nhớ nhỏ.** Chỉ đo tới 100.000 giao dịch; các mức 1 triệu và 5 triệu không chạy được trong thời gian và RAM cho phép. Một lần thử ở 100.000 với cấu hình bộ nhớ cũ vượt giới hạn một giờ khi máy phải dùng swap.
2. **Hiệu năng `process-day`.** Ở 10.000 giao dịch, một lần đo riêng cho thấy job mất khoảng 208 giây, trong đó các lệnh đếm chiếm khoảng 91 giây. Đây là điểm cần tối ưu.
3. **Chưa phải cụm phân tán.** Spark chạy `local`; kết quả về mức song song không suy rộng cho cụm nhiều máy.
4. **Dashboard** dựng thủ công, chưa tự động provision.
5. **Chưa chạy đầy đủ:** kịch bản chạy mẫu đầu cuối bằng tay cho `backfill` kèm bước `validate`; hai kịch bản demo 2 và 5 sau khi sửa; thí nghiệm chưa đạt ghi theo kết quả thật. `[CẦN KIỂM LẠI trước khi nộp]`
6. Chưa lưu lịch sử đối soát theo phiên bản; chưa có khóa chống hai lần chạy đồng thời cùng phạm vi.

### 4.4. Kết luận và hướng phát triển
**Kết luận.** Đề tài đã xây dựng được đường ống đầu cuối từ sinh dữ liệu, thu nhận luồng và lô, xử lý theo tầng, kiểm soát chất lượng, đối soát, tính số dư đến kho phân tích, dashboard và điều phối. Tính đúng đắn được kiểm bằng bộ đáp án độc lập và kiểm thử trên hạ tầng thật. `[CHỜ SỐ ĐO: kết luận về hiệu năng]`

**Hướng phát triển:**
- Giảm số lần đếm và tái sử dụng dữ liệu đã tính trong `process-day`.
- Chạy trên cụm Spark nhiều máy và đo lại ở quy mô lớn.
- Thu nhận thay đổi từ cơ sở dữ liệu nguồn (CDC, ví dụ Debezium).
- Lưu lịch sử đối soát; tự động dựng dashboard; chạy integration test trong CI.

---

## PHỤ LỤC (gợi ý)
- A. Lệnh chạy và kịch bản demo: `docs/demo-scenarios.md`, `docs/runbook.md`.
- B. Từ điển dữ liệu: `docs/data-dictionary.md`.
- C. Báo cáo kiểm thử: `docs/test-report.md`.
- D. Các quyết định thiết kế: `docs/adr/` (ADR-0001 đến ADR-0014, ADR-0004b, ADR-0017, ADR-0019).

## TÀI LIỆU THAM KHẢO
- [1] Apache Spark, *Structured Streaming Programming Guide*. https://spark.apache.org/docs/latest/streaming/
- [2] Apache Spark, *SQL Performance Tuning*. https://spark.apache.org/docs/latest/sql-performance-tuning/
- [3] Apache Spark, *Parquet Files*. https://spark.apache.org/docs/latest/sql-data-sources-parquet.html
- [4] Apache Kafka, *Documentation*. https://kafka.apache.org/documentation/
- [5] Confluent / librdkafka, *Idempotent Producer Documentation*.
- [6] JSON Schema, *Draft 2020-12 Specification*.

`[CẦN KIỂM LẠI: mở từng liên kết, ghi ngày truy cập; bổ sung giáo trình môn học và tài liệu MinIO, PostgreSQL, Airflow, Metabase, DuckDB]`

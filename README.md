# N06 — Pipeline Dữ liệu Lớn cho Giao dịch Ngân hàng Mô phỏng

[![Python 3.11](https://img.shields.io/badge/Python-3.11.x-3776AB?logo=python&logoColor=white)](docs/compatibility-matrix.md)
[![Apache Spark 3.5.8](https://img.shields.io/badge/Spark-3.5.8-E25A1C?logo=apachespark&logoColor=white)](docs/compatibility-matrix.md)
[![Apache Kafka 3.7.2](https://img.shields.io/badge/Kafka-3.7.2-231F20?logo=apachekafka&logoColor=white)](docker-compose.yml)
[![PostgreSQL 16.6](https://img.shields.io/badge/PostgreSQL-16.6-4169E1?logo=postgresql&logoColor=white)](docker-compose.yml)
[![Apache Airflow 3.4.0](https://img.shields.io/badge/Airflow-3.4.0-017CEE?logo=apacheairflow&logoColor=white)](dags/README.md)
[![Metabase v0.64.9](https://img.shields.io/badge/Metabase-v0.64.9-509EE3?logo=metabase&logoColor=white)](sql/dashboard_queries/README.md)
[![Ruff](https://img.shields.io/badge/Code%20Style-Ruff-D7FF64?logo=ruff&logoColor=black)](pyproject.toml)

Hệ thống pipeline dữ liệu lớn (Streaming + Batch Lakehouse) mô phỏng xử lý, kiểm soát chất lượng và đối soát giao dịch ngân hàng end-to-end: **Contract-first Generator → Kafka → Spark Structured Streaming → MinIO (Raw / Bronze / Silver / Quarantine / Gold) → PostgreSQL Data Mart → Metabase**, điều phối theo ngày nghiệp vụ bằng **Apache Airflow**.

---

## Mục lục

- [Tính năng cốt lõi](#tính-năng-cốt-lõi)
- [Kiến trúc hệ thống](#kiến-trúc-hệ-thống)
- [Hạ tầng & Cổng dịch vụ](#hạ-tầng--cổng-dịch-vụ)
- [Yêu cầu hệ thống & Cài đặt](#yêu-cầu-hệ-thống--cài-đặt)
- [Vận hành nhanh (End-to-End)](#vận-hành-nhanh-end-to-end)
- [Tham chiếu CLI (`n06`)](#tham-chiếu-cli-n06)
- [Điều phối, BI & Benchmark](#điều-phối-bi--benchmark)
- [Kiểm thử & Cổng chất lượng](#kiểm-thử--cổng-chất-lượng)
- [Cấu trúc thư mục & Tài liệu](#cấu-trúc-thư-mục--tài-liệu)

---

## Tính năng cốt lõi

- **Sinh dữ liệu tất định theo hợp đồng (`N06_INPUT_CONTRACT_V1`)**:
  - Hỗ trợ `canonical_json`, `draw()` SHA-256 rejection sampling, UUIDv5, external k-way merge sort theo `(event_time, ordinal)`, phân phối `UNIFORM_DISTINCT_PAIR` / `HOT_ACCOUNT_V1` và tiêm lỗi có kiểm soát (`fault_injection`) kèm `ground_truth` tách biệt.
- **Ingestion bền vững & Idempotent**:
  - Kafka Idempotent Producer (`confluent-kafka==2.16.2`) kết hợp Spark Structured Streaming (`foreachBatch`, chế độ `availableNow` hoặc liên tục) ghi bất biến tầng **Raw** và **Bronze** trên MinIO (S3A), ghi nhận tiến độ vào `ingest_batches`.
  - Nạp sao kê ngân hàng & `control_report.json` theo đúng lịch phát hành (`file_available_at <= as_of_time`) với biên nhận `_ingest/` và kiểm tra `sha256`.
- **Kiểm soát chất lượng (Data Quality) & Quarantine**:
  - Kiểm tra JSON Schema Draft 2020-12 và 17 quy tắc nghiệp vụ ưu tiên (100% Spark SQL, không Python UDF).
  - Tự động tách bản ghi lỗi sang `quarantine.records`, phát hiện xung đột khóa (`EVENT_ID_CONFLICT`, `BUSINESS_KEY_CONFLICT`) sang `silver.key_conflicts`, và áp dụng **Quality Gate** chặn publish nếu vượt ngưỡng sai lệch so với `control_report.json` hoặc ngưỡng xung đột.
- **Đối soát 8 trạng thái & Late Correction**:
  - Đầy đủ 8 trạng thái: `MATCHED`, `PENDING`, `MISSING_INTERNAL`, `MISSING_EXTERNAL`, `AMOUNT_MISMATCH`, `CURRENCY_MISMATCH`, `DUPLICATE_INTERNAL`, `DUPLICATE_EXTERNAL`.
  - Tính `fact_daily_balances` trên `decimal(38,0)` kèm kiểm tra tràn `BIGINT`, bảo toàn `first_seen_at` / `resolved_at` qua nhiều mốc `as_of_time` và chặn ghi đè mốc cũ (`ExitCode 18`).
- **Atomic Snapshot Commit & Star Schema Data Mart**:
  - Commit metadata nguyên tử trên PostgreSQL (`n06_control`) bằng `pg_advisory_xact_lock` theo nguyên tắc *last-committed-wins*.
  - Nạp Star Schema (`dim_date`, `dim_channel`, `dim_transaction_type`, `dim_account`, `fact_transactions`, `fact_reconciliation`, `fact_daily_balances`) vào `n06_mart` qua staging + 1 transaction duy nhất, phân quyền đọc riêng qua `n06_mart_ro` và `n06_control_ro`.

---

## Kiến trúc hệ thống

```mermaid
flowchart LR
    GEN[n06 generate<br/>Contract V1] -->|events| PUB[n06 publish]
    PUB --> KAFKA[(Kafka 3.7.2)]
    KAFKA --> STREAM[n06 stream<br/>Spark Structured Streaming]
    STREAM --> MINIO_RB[(MinIO S3A<br/>Raw + Bronze)]
    GEN -->|statements + accounts + control_report| STMT[n06 ingest-statements]
    STMT --> MINIO_ST[(MinIO S3A<br/>Statements)]
    MINIO_RB --> PDAY[n06 process-day<br/>Silver + Quarantine + Recon + Gold]
    MINIO_ST --> PDAY
    PDAY --> CTRL[(PostgreSQL<br/>n06_control)]
    PDAY --> GOLD[(MinIO S3A<br/>Gold Parquet)]
    GOLD --> MART_LOAD[n06 load-mart<br/>Staging + 1 TX]
    MART_LOAD --> MART[(PostgreSQL<br/>n06_mart)]
    MART -->|n06_mart_ro| MB[Metabase v0.64.9<br/>profile bi]
    CTRL -->|n06_control_ro| MB
    AF[Airflow 3.4.0<br/>profile orchestration] -.->|BashOperator: n06 CLI| PDAY
    AF -.->|BashOperator: n06 CLI| MART_LOAD
```

---

## Hạ tầng & Cổng dịch vụ

Toàn bộ dịch vụ được định nghĩa trong [`docker-compose.yml`](docker-compose.yml) và tách theo 3 Compose profile để tiết kiệm tài nguyên:

| Dịch vụ | Image / Build | Profile | Cổng Host mặc định | Vai trò |
|---|---|---|---|---|
| **Kafka** (KRaft) | `apache/kafka:3.7.2` | `core` | `19092` (internal `9092`) | Message broker nhận sự kiện giao dịch |
| **MinIO** | `minio/minio:RELEASE.2024-11-07T00-52-20Z` | `core` | API `19000` · Console `19001` | Object Store S3A (Raw, Bronze, Silver, Quarantine, Gold, Statements) |
| **PostgreSQL** | `postgres:16.6-bookworm` | `core` | `15432` | Lưu 4 DB: `n06_control`, `n06_mart`, `n06_airflow`, `n06_metabase` |
| **Spark** | `n06-spark:3.5.8-py311` ([Dockerfile](infra/spark/Dockerfile)) | `core` | Spark UI `18080` | Cụm xử lý PySpark 3.5.8 + Hadoop AWS 3.3.4 + JDK 17 |
| **Airflow** | `n06-airflow:3.4.0-py311` ([Dockerfile](infra/airflow/Dockerfile)) | `orchestration` | Web UI `18081` | Điều phối DAG ngày (`daily`) và `backfill` (`Asia/Ho_Chi_Minh`) |
| **Metabase** | `metabase/metabase:v0.64.9` | `bi` | Web UI `13000` | Dashboard trực quan hóa dữ liệu mart & quality metrics |

> **Lưu ý:** Toàn bộ cổng host và thông tin xác thực được cấu hình qua `.env` (sinh tự động bằng `n06 init-local`, không commit vào git).

---

## Yêu cầu hệ thống & Cài đặt

### 1. Yêu cầu tài nguyên & công cụ

- **Công cụ:** Python `3.11.x` ([ADR-0001](docs/adr/0001-bo-phien-ban.md)), [`uv`](https://docs.astral.sh/uv/), Docker Engine + Docker Compose v2.
- **Cấu hình tối thiểu (`demo` / `test` — `n06 doctor` tự động kiểm tra):** `>= 2 CPU cores`, `>= 4.0 GiB RAM`, `>= 5.0 GiB` ổ đĩa trống.
- **Cấu hình khuyến nghị (`benchmark` 1.000.000+ giao dịch):** `>= 4 CPU cores`, `>= 8.0 GiB RAM` cho Docker/WSL2; tắt `bi` và `orchestration` để dành RAM cho Spark và Kafka.

### 2. Cài đặt từ clone sạch

```bash
# 1. Cài đặt môi trường Python 3.11 và dev dependencies
uv sync --extra dev
# (Nếu cần chạy benchmark E1–E8 với DuckDB & Matplotlib: uv sync --extra dev --extra benchmark)

# 2. Kích hoạt venv (hoặc dùng prefix `uv run` cho các lệnh sau)
source .venv/bin/activate
```

### 3. Khởi tạo hạ tầng & kiểm tra sức khỏe (`init-local` → `compose up` → `doctor`)

Thực hiện đúng theo thứ tự sau trên máy mới:

```bash
# Bước 1: Sinh file .env cục bộ với secret ngẫu nhiên an toàn (không lộ secret ra terminal)
n06 init-local --profile demo

# Bước 2: Khởi động hạ tầng lõi (Kafka, MinIO, PostgreSQL, Spark)
docker compose --profile core up -d --wait

# Bước 3: Tạo bucket object store theo profile (giữ nguyên .env đã sinh)
n06 init-local --profile demo --require-buckets

# Bước 4: Kiểm tra toàn diện cấu hình, Python, tài nguyên, Docker, dịch vụ và bucket
n06 doctor --profile demo
```

<details>
<summary>Lưu ý về giới hạn dung lượng (Scale Guard) và trạng thái <code>PASS_WITH_WARNINGS</code></summary>

- Mục `[limits]` trong [`config/default.toml`](config/default.toml) (ghi đè bằng `N06__LIMITS__*`) bảo vệ ổ đĩa trước khi sinh dữ liệu lớn (`min_free_disk_gb_reserve`, `generator_bytes_per_tx` đo thực tế ở [`docs/measurements/generator-bytes-per-tx.md`](docs/measurements/generator-bytes-per-tx.md)). Nếu vượt trần `max_transactions` hoặc thiếu đĩa, `n06 generate` / `n06 doctor` thoát mã `16`.
- Do `pipeline_bytes_per_tx` mặc định chưa đặt, `n06 doctor` sẽ trả về `PASS_WITH_WARNINGS` (mã thoát `0`, hạng mục `capacity.limits` có cảnh báo). Có thể đặt trần khuyến nghị trong `.env`, ví dụ `N06__LIMITS__MAX_TRANSACTIONS=1000000`.
- Tạo bucket chỉ hỗ trợ path-style (`object_store.path_style_access = true`) trên MinIO/S3 tương thích.

</details>

---

## Vận hành nhanh (End-to-End)

Ví dụ luồng chạy sạch trên dữ liệu mẫu `generator.demo-clean.json` (30 giao dịch, 100% `MATCHED`):

```bash
# 1. Sinh dữ liệu nguồn từ hợp đồng V1
n06 generate \
  --generator-config contracts/N06_INPUT_CONTRACT_V1/config/generator.demo-clean.json \
  --out data/demo-clean

# 2. Đẩy events lên Kafka và chạy Spark Streaming ghi Raw + Bronze
N06__KAFKA__BOOTSTRAP_SERVERS=localhost:19092 \
  n06 publish --profile default --source-dir data/demo-clean/source --allow-non-empty-topic
n06 stream --profile default --available-now
n06 wait-ingestion --profile default --dataset-id n06-demo-clean --source-dir data/demo-clean/source

# 3. Nạp sao kê lên MinIO, chạy process-day (Silver/Quarantine/Recon/Gold) và nạp Data Mart
N06__OBJECT_STORE__ENDPOINT=http://localhost:19000 \
  n06 ingest-statements --profile default --source-dir data/demo-clean/source \
    --dataset-id n06-demo-clean --as-of-time 2026-01-05T00:00:00Z

n06 process-day --profile default --dataset-id n06-demo-clean --as-of-time 2026-01-05T00:00:00Z
n06 load-mart --profile default --dataset-id n06-demo-clean --from-date 2026-01-01 --to-date 2026-01-03
```

> Xem đầy đủ 5 kịch bản trình diễn (chạy sạch, 8 trạng thái đối soát, quarantine negative suite, `QUALITY_GATE_BLOCKED`, late correction 3 mốc `as_of_time`) tại [`docs/demo-scenarios.md`](docs/demo-scenarios.md).

---

## Tham chiếu CLI (`n06`)

Xem trợ giúp chi tiết của từng lệnh bằng `n06 <subcommand> --help`.

### Danh sách lệnh

| Lệnh | Mô tả |
|---|---|
| `n06 init-local` | Sinh `.env` từ `.env.example` và tạo bucket MinIO theo profile (`--require-buckets`, `--skip-buckets`) |
| `n06 doctor` | Kiểm tra cấu hình, Python 3.11, CPU/RAM/Disk, Docker, 4 dịch vụ lõi và bucket (`--json`, `--transactions`) |
| `n06 generate` | Sinh dataset theo cấu hình generator JSON sau khi kiểm tra ngưỡng dung lượng `[limits]` |
| `n06 publish` | Đẩy `events` lên Kafka bằng Idempotent Producer (`--allow-non-empty-topic`, giới hạn tốc độ) |
| `n06 stream` | Chạy Spark Structured Streaming đọc Kafka và ghi Raw + Bronze + cập nhật `ingest_batches` (`--available-now`) |
| `n06 wait-ingestion` | Chờ tới khi toàn bộ bản ghi `events` của dataset đã được commit xuống Raw |
| `n06 ingest-statements` | Tải sao kê + `control_report.json` hợp lệ tại `as_of_time` lên MinIO kèm biên nhận `_ingest/` |
| `n06 process-day` | Chạy pipeline Bronze → Silver → Quarantine/Conflicts → Reconciliation → Gold và commit atomic |
| `n06 load-mart` | Đọc Gold Parquet đã commit và nạp vào PostgreSQL `n06_mart` qua staging + 1 transaction |
| `n06 backfill` | Điều phối tuần tự `process-day` + `load-mart` theo khoảng ngày `[from_date, to_date]` (`--mart-only`) |
| `n06 validate` | Đối chiếu kết quả đối soát với `ground_truth` độc lập tại một `as_of_time` |
| `n06 benchmark` | Chạy bộ thí nghiệm benchmark `E1`–`E8` theo [ADR-0007](docs/adr/0007-do-benchmark.md) và xuất CSV/JSON/biểu đồ |

### Bảng mã thoát (`ExitCode`)

| Mã thoát | Tên mã | Ý nghĩa |
|---|---|---|
| `0` | `OK` | Mọi kiểm tra hoặc thao tác thành công |
| `2` | `CLI_USAGE_ERROR` | Sai cú pháp dòng lệnh hoặc tham số CLI không hợp lệ |
| `10` | `CONFIG_ERROR` | Thiếu biến môi trường bắt buộc, thiếu `.env`, hoặc cấu hình `config/*.toml` không hợp lệ |
| `11` | `PYTHON_ENV_ERROR` | Phiên bản Python không thuộc nhánh `3.11.x` ([ADR-0001](docs/adr/0001-bo-phien-ban.md)) |
| `12` | `RESOURCE_ERROR` | Tài nguyên máy chủ dưới ngưỡng tối thiểu (`CPU >= 2`, `RAM >= 4.0 GiB`, `Disk >= 5.0 GiB`) |
| `13` | `DOCKER_ERROR` | Thiếu Docker CLI, thiếu `docker compose`, hoặc Docker daemon chưa chạy |
| `14` | `SERVICE_ERROR` | Service (`kafka`, `minio`, `postgres`, `spark`) tắt/`unhealthy`, thiếu bucket, hoặc `QUALITY_GATE_BLOCKED` |
| `15` | `KAFKA_DELIVERY_ERROR` | Lỗi giao nhận Kafka khi `publish` (không thể retry) |
| `16` | `CAPACITY_ERROR` | Không đủ dung lượng ổ đĩa hoặc vượt trần `limits.max_transactions` |
| `17` | `WORKLOAD_UNAVAILABLE` | Thí nghiệm/workload benchmark chưa khả dụng trên nhánh hiện tại |
| `18` | `EARLIER_AS_OF_ERROR` | Từ chối ghi đè bằng `as_of_time` cũ hơn mốc đã xử lý (trừ khi truyền `--allow-earlier-as-of`) |

---

## Điều phối, BI & Benchmark

- **Airflow (`--profile orchestration`)**:
  - Dựng từ `n06-spark:3.5.8-py311` ([`infra/airflow/Dockerfile`](infra/airflow/Dockerfile)), chạy `spark-submit` trực tiếp qua `BashOperator` (không mount Docker socket).
  - Gồm 2 DAG trong [`dags/`](dags/): [`n06_daily_pipeline.py`](dags/n06_daily_pipeline.py) và [`n06_backfill_pipeline.py`](dags/n06_backfill_pipeline.py).
  - Khởi chạy (nên tắt `bi` trước nếu thiếu RAM): `docker compose --profile core --profile orchestration up -d --wait` (UI tại `http://localhost:18081`).
- **Metabase BI (`--profile bi`)**:
  - Khởi chạy: `docker compose --profile core --profile bi up -d --wait` (UI tại `http://localhost:13000`).
  - Bộ 8 truy vấn dashboard (gồm `07_discrepancy_drilldown.sql` truy vết sai lệch và `08_quality_metrics.sql`) nằm tại [`sql/dashboard_queries/`](sql/dashboard_queries/README.md), dùng user chỉ đọc `n06_mart_ro` và `n06_control_ro`.
- **Benchmark (`E1`–`E8`)**:
  - Phương pháp đo ghi tại [`docs/benchmark-method.md`](docs/benchmark-method.md), script chạy tự động tại [`scripts/run_benchmarks.sh`](scripts/run_benchmarks.sh), kết quả xuất ra [`reports/`](reports/README.md).

---

## Kiểm thử & Cổng chất lượng

Toàn bộ các cổng kiểm tra bắt buộc trước khi merge hoặc nghiệm thu:

```bash
# 1. Cổng tĩnh & Hợp đồng dữ liệu (không cần Docker)
python contracts/N06_INPUT_CONTRACT_V1/tools/verify_contract.py   # Kiểm tra 14/14 hợp đồng dữ liệu
python scripts/check_rules.py                                      # Quy tắc cứng (cấm hardcode, rò ground truth)
ruff check .                                                       # Lint mã nguồn
ruff format --check .                                              # Kiểm tra format chuẩn
pytest tests/unit -q                                               # Toàn bộ unit tests

# 2. Smoke & Integration tests (yêu cầu `docker compose --profile core up -d --wait`)
bash scripts/smoke.sh                                              # Smoke test Spark <-> MinIO (S3A) & Kafka
pytest tests/integration/test_backfill_e2e.py -v                   # Ví dụ chạy integration test trên hạ tầng thật
```

> Trạng thái và bằng chứng chạy test thực tế được ghi nhận trung thực tại [`docs/test-report.md`](docs/test-report.md).

---

## Cấu trúc thư mục & Tài liệu

```text
.
├── config/                   # Cấu hình đa tầng (default, demo, benchmark, test) — không chứa secret
├── contracts/                # Hợp đồng dữ liệu N06_INPUT_CONTRACT_V1 (1.0.0) — bất biến
│   └── N06_INPUT_CONTRACT_V1/{schemas,config,fixtures,tools}
├── dags/                     # Airflow DAGs (daily & backfill)
├── docs/                     # Đặc tả, ADR, từ điển dữ liệu, runbook, kịch bản demo, test report
├── infra/                    # Dockerfile (Spark, Airflow) và init scripts (PostgreSQL)
├── reports/                  # Kết quả benchmark & biên bản review
├── scripts/                  # check_rules.py, smoke.sh, run_benchmarks.sh, stop_hook.sh
├── sql/
│   ├── migrations/           # DDL migrations cho n06_control và n06_mart
│   └── dashboard_queries/    # 8 truy vấn Metabase (n06_mart_ro & n06_control_ro)
├── src/n06/
│   ├── cli/                  # Entrypoint CLI `n06` và exit codes
│   ├── domain/  generator/  producer/  ingestion/
│   ├── spark_jobs/  quality/  reconciliation/  storage/
│   └── control/  warehouse/  observability/
└── tests/
    ├── unit/  integration/  e2e/
    ├── harness/              # Oracle đọc ground truth (cấm import từ src/)
    └── fixtures/             # Fixture kiểm thử bổ sung
```

### Tài liệu nên đọc theo thứ tự

1. [`docs/spec.md`](docs/spec.md) — Đặc tả triển khai chính thức (v1.2).
2. [`docs/TASKS.md`](docs/TASKS.md) & [`PROGRESS.md`](PROGRESS.md) — Phân rã công việc và tiến độ từng milestone.
3. [`docs/adr/`](docs/adr/) — Các quyết định kiến trúc (Architecture Decision Records).
4. [`docs/data-dictionary.md`](docs/data-dictionary.md) — Từ điển dữ liệu chi tiết các tầng Raw → Mart.
5. [`docs/runbook.md`](docs/runbook.md) — Quy trình vận hành, xử lý sự cố, restart, backfill và drill-down.
6. [`docs/compatibility-matrix.md`](docs/compatibility-matrix.md) — Ma trận tương thích phiên bản và checksum đã kiểm chứng.
7. [`CLAUDE.md`](CLAUDE.md) — Quy tắc làm việc cho coding agent và quy trình CI.

<details>
<summary>Thiết lập bảo vệ nhánh GitHub (làm một lần khi khởi tạo repo)</summary>

1. Cập nhật `.github/CODEOWNERS` với tài khoản GitHub thật của các thành viên.
2. Bật Branch Protection cho `main`: yêu cầu Pull Request, check `ci / checks` xanh và duyệt từ code owner.
3. Tạo nhãn `contract-change` cho PR được phép sửa `contracts/` hoặc `tests/fixtures/` (khi chạy `check_rules.py` cục bộ cho commit chứa `contracts/`, đặt `N06_ALLOW_CONTRACT_CHANGE=1`).

</details>

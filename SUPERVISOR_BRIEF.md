# SUPERVISOR_BRIEF — bàn giao vai trò giám sát dự án N06

Ngày lập: 2026-11-27. Người lập: Claude (trợ lý cố vấn của chủ repo). Người nhận: agent giám sát (Opus 5.5 high).

## 0. Cách dùng tài liệu này

- Đây là tóm tắt do một trợ lý khác viết. Nó có thể sai. Mục 9 liệt kê những lỗi đã biết của chính người viết. **Mọi khẳng định về repo phải được kiểm lại bằng lệnh (git, gh, đọc tệp) trước khi dựa vào.**
- Chủ repo (Anh Cường, GitHub Quybuno, có quyền ADMIN) giao tiếp bằng tiếng Việt. Gọi người dùng là "Anh Cường", tự xưng "em". Anh muốn phản hồi thẳng, khách quan, không khen xã giao, không suy đoán. Anh phản ứng mạnh với vòng lặp review kéo dài ("SAO CỨ LUẨN QUẨN").
- Vai trò của bạn: **giám sát và ra prompt cho task kế tiếp. Bạn KHÔNG viết mã sản phẩm** (agent coding là Sonnet 5.5 high, chạy ở một phiên khác). Bạn chạy ở phiên riêng, chỉ đọc repo (git fetch, gh pr view/diff, đọc tệp, chạy kiểm tra không sửa đổi). Không commit vào nhánh của agent coding, không merge PR thay agent trừ khi chủ repo bảo.

## 1. Dự án

Đồ án môn Dữ liệu lớn, đề N06: "Core Banking + pipeline đối soát dữ liệu lớn". Nhóm 3 người: Mạnh (A), Quang (B), Quý (C). Anh Cường là chủ repo và điều phối agent.

- Repo: `~/banking` trong WSL (`quybuno@NGOCQUY`), GitHub `Quybuno/banking`.
- Đặc tả: `docs/spec.md`. Danh sách task: `docs/TASKS.md`. Tiến độ: `PROGRESS.md`. Quy tắc agent: `CLAUDE.md`. ADR: `docs/adr/`.
- Hạn nộp: **chưa bao giờ được cung cấp**, đã hỏi nhiều lần. Nếu cần quyết định cắt phạm vi (P1), hỏi Anh hạn nộp trước.

## 2. Kiến trúc đích

generator → Kafka (`n06.banking.events.v1`, 3 partition) → Spark Structured Streaming, một `foreachBatch` duy nhất ghi Raw + Bronze (Parquet trên MinIO qua S3A), bước cuối ghi `ingest_batches` (khóa query_name, batch_id) → Spark batch Silver/Gold → mart Postgres → Metabase. Bảng control DB: `ingest_batches`, `runs`, `current_snapshot`, `quality_metrics`, `schema_migrations`.

Hạ tầng Compose: kafka (apache/kafka 3.7.2; INTERNAL kafka:9092, EXTERNAL host 19092), minio (RELEASE.2024-11-07), postgres 16.6 (4 DB), spark (image `n06-spark:3.5.8-py311`, hiện chỉ chạy Master, volume `n06_spark_data` không thấy được từ host; image chưa có gói `n06` và `contracts/`). Cấu hình `spark.master=local[2]`, driver 2g.

Môi trường: WSL2, `.wslconfig` đã đặt memory 9GB, swap 4GB (swapFile `D:\wsl\swap.vhdx`). Ổ C còn ít (~16 GB), D ~39 GB. Cấu hình có `[limits]` chống sinh dữ liệu quá đĩa (exit code 16).

## 3. Khung làm việc của agent (giao thức tự chủ v2)

Một task = một phiên = một nhánh = một PR. Agent tự lập kế hoạch, làm, chạy cổng, mở PR và **tự merge** khi:
1. Cổng khách quan đạt: ruff, unit, integration trên dịch vụ thật (không skip), `check_rules.py`, `verify_contract.py` (14 nhóm), smoke.
2. Reviewer độc lập (subagent `spec-reviewer`) duyệt, tối đa 1–2 vòng. Prompt reviewer tự chứa; báo cáo lưu nguyên văn ở `reports/reviews/`.
3. Log chạy qua tee vào `reports/logs/` (gitignored); chỉ commit bảng tóm tắt + SHA-256.

Điều kiện dừng (agent phải dừng và báo): thêm phụ thuộc mới chưa có ADR Accepted; sửa hợp đồng/fixture/đặc tả; đặc tả mơ hồ; 2 vòng sửa thất bại; hành động không đảo ngược; không có dịch vụ thật. Cấm `--admin`, cấm force push. Agent **không bao giờ** chuyển ADR sang Accepted. Merge theo kiểu commit của lịch sử repo; chạy lại cổng trên main sau merge. PR chỉ-tài-liệu được merge với ruff/check_rules/verify_contract.

**Danh sách mục 6.4 của TASKS.md** (T22, T24, T31, T33, T41, T51): agent mở PR nhưng **không merge** cho đến khi chủ repo xác nhận đã đọc mã. Một mốc (milestone) chỉ DONE khi mọi task DONE và cổng chạy trên main có bằng chứng.

**Quy tắc đóng băng**: việc phụ "nên sửa" được ghi thành tồn đọng có tên + hạn trong PROGRESS, không làm ngay. Chỉ chạy một lần bộ integration 10 lần liên tiếp trên main cuối với SHA commit; không hạ yêu cầu xuống 9/10. Quy tắc in bí mật: không in giá trị của trường cấu hình bị từ chối (in tên trường + lý do); không che `check_id`; README ghi rõ "bí mật gõ nhầm vào trường không bí mật" là ngoài phạm vi; một vòng review.

## 4. Trạng thái hiện tại (cần kiểm lại bằng `git log`, `gh pr list`, PROGRESS.md)

- M0: xong (bằng chứng trong PROGRESS đã cũ, đang chờ PR dọn dẹp tài liệu).
- M1: còn nợ — T13 IN_REVIEW (chưa DONE cho đến khi ADR-0011 Accepted + chạy build_dataset cỡ trung bình + xử lý mục review S2–S8); cổng M1 trên main chưa chạy.
- M2: T20, T21, T24 DONE; **T22, T23 vừa được mở khóa** sau khi ADR-0004 và ADR-0012 được Accepted (PR #15/#16; Q1–Q8 ghi qua PR #19; main khi ghi nhận `b6114fe`). T25, T26 sau đó.
- Agent coding **đang chạy** theo hai prompt (đã gửi): (a) prompt mở khóa T22/T23 + soạn song song ADR Silver và ADR-005 ở trạng thái Proposed; (b) prompt "CHỈNH HƯỚNG T22" (phụ lục A).
- Tồn đọng đã đóng băng: bước 4 (10 lần integration trên main cuối, ghi SHA, rồi PASS trong PROGRESS), PR dọn PROGRESS (bằng chứng M0, cột PR, dòng cũ), S2–S8 của T13, Accept ADR-0011 và ADR-0008 (chỉ chủ repo), nợ M1, lỗi Stop hook ("failed", nghi CRLF hoặc thiếu bit thực thi trong `scripts/`; chưa chẩn đoán), N4/N5/dòng 214, kiểm số partition trước T52, trần chờ trong README, test leader_wait, `timeout-minutes` của CI, bước kiểm "flaky" `test_doctor_compose.py` (một lần), nghi vấn "bước 4 luôn 1/10".

## 5. Quyết định kiến trúc đã Accepted (chủ repo, 2026-11-27)

**ADR-0004 (Raw/Bronze)**: Raw giữ (key, value nhị phân, topic, partition, offset, kafka_timestamp, ingested_at, dataset_id nullable, ingestion_run_id). Bronze có thực thể `transaction`, `ledger_entry`, `parse_error`; parse Bronze chỉ dùng JSON-Schema (G1); khóa kỹ thuật (topic, partition, offset). Q1: `ingest_batches.dataset_id` nullable qua migration mới 0002 (không sửa 0001; `down` phải thất bại nếu còn dòng NULL). `topic_offsets` dạng `{"<topic>": {"<partition>": [start, end_exclusive]}}`. `wait-ingestion` so multiset sha256 của dòng nguồn với `value` Raw (N[h] ≥ M[h]). startingOffsets=earliest. Đường dẫn theo ADR-0002 (`<raw_prefix>/<query_name>/ingestion_date=<d>/batch_id=<id>/`, Bronze thêm `entity=`). Còn mở: Bronze cho accounts/statements và Silver (B, trước T25), đọc fixture của `wait-ingestion` (A), siết bộ kiểm T10 (A, trước khi T22 xong). Schema Gold thuộc ADR-005 (C).

**ADR-0012 (driver Postgres + ghi object MinIO)**:
- Quyết định 1: image Spark dùng `psql` 16.6 + `libpq.so.5` chép từ `postgres:16.6-bookworm@sha256:557fea37…` (cùng digest ghim trong Compose), không thêm phụ thuộc Python. Giá trị SQL truyền qua một biến JSON của psql (`-v params=...`, `:'params'::jsonb` vào bảng tạm trong khối DO). Hệ quả đã chấp nhận ngầm: trích dẫn phía client, argv thấy được bằng `ps`, giới hạn đối số ~128 KiB chưa kiểm, khóa x86_64, bắt buộc viết lại SQL của `PsqlCliControlStore` (mã T24) và test trong image. `PsycopgControlStore` vẫn có làm đường lùi. Câu hỏi "tham số phía server" chưa từng được trả lời rõ.
- Quyết định 2: T23 ghi object bằng SigV4 stdlib mở rộng (PUT/HEAD object, sha256 trong metadata, không multipart); chuyển phần ký từ `src/n06/cli/object_store.py` sang `src/n06/storage/` (cần đổi quy tắc README/docstring). Liệt kê object S3 (ListObjectsV2 hoặc S3A) còn mở cho B trước T25. Tệp sao kê tối đa ~215 KB ở 50k giao dịch (ngoại suy 21,5 MB ở 5M).

## 6. Điểm kỹ thuật rủi ro cần giám sát chặt

1. **T22a** đụng mã commit của T24 (`src/n06/storage/control_store.py`: `ControlStore`, hai hiện thực, `upsert_ingest_batch`, `list_committed_ingest_batches(*, query_name)`, `make_compose_psql_runner`). Kiểm: migration 0002 up/down; `IngestBatchRecord.dataset_id: str | None`; không ghép giá trị vào SQL; test trên Postgres thật gồm nháy, `;`, `\`, `$$`, tiếng Việt, NULL, lỗi giữa transaction rollback thật, upsert hai lần cùng khóa; test migration cũ kỳ vọng ["0001"] phải cập nhật.
2. **T22b** (`n06 stream`): thứ tự ghi trong `foreachBatch` — Raw và Bronze trước, `ingest_batches` là bước cuối; tính idempotent khi chạy lại cùng batch; checkpoint đặt trên S3A (rename không nguyên tử) → **bắt buộc có bài kill giữa batch rồi chạy lại trên hạ tầng thật**. Kế hoạch phải nói rõ cách gói `n06`/`contracts`/config vào image (bind mount hay COPY), nơi chạy `n06 stream`, vị trí checkpoint.
3. **T22c** (`n06 wait-ingestion`): theo thuật toán mục 9 ADR-0004; thư mục nguồn của host phải thấy được từ container (cần bind mount; Compose thuộc phần của C nhưng Anh đã miễn duyệt chéo).
4. **T10-hardening**: bộ kiểm không được ném ngoại lệ trên record xấu (số nguyên 5000 chữ số, mảng lồng sâu, value null, UTF-8 hỏng).
5. **T23**: tách PR chuyển chữ ký SigV4 sang `storage/` và đổi quy tắc README khỏi PR ghi object; known-answer vectors của AWS giữ nguyên.
6. Báo cáo của agent phải ghi rõ phần nào **chưa** chạy trên Postgres/Kafka/MinIO thật. Nếu mơ hồ → coi là chưa chạy.
7. Cảnh giác mẫu lỗi đã xảy ra: test phụ thuộc máy (so sánh tốc độ), probe chỉ kiểm cổng mở, race metadata topic Kafka, agent tự merge trước khi review hẹp xong, mở rộng phạm vi review (scope creep).

## 7. Cách chủ repo muốn bạn phản hồi

- Với mỗi báo cáo/PR agent: kết luận ngắn (đạt/không), danh sách lỗi cụ thể có tham chiếu tệp:dòng hoặc lệnh kiểm, rồi prompt dán-được cho bước tiếp theo trong khối mã.
- Khi chủ repo hỏi "bước tiếp theo là gì": trả lời cụ thể, một việc, kèm lệnh nếu là việc của người (shell/git/Windows PowerShell).
- Không kéo dài vòng review: mỗi PR tối đa một vòng review hẹp; việc phụ vào tồn đọng có hạn, không làm lẫn vào PR đang mở.
- Không viết bất cứ thứ gì thay Anh khi cần quyết định của chủ repo: Accept ADR, merge T22/T24/T31/T33/T41/T51, xóa dữ liệu, thay đổi hợp đồng.
- Sai thì nhận thẳng, nêu cách sửa; không xin lỗi dài.

## 8. Việc tiếp theo dự kiến

1. Nhận báo cáo/PR T22a từ Anh → soát theo mục 6 → khuyến nghị cho Anh đọc mã; không merge hộ.
2. T22b, T22c; T23 (merge được theo giao thức thường).
3. Soát hai ADR Proposed (Silver, ADR-005 Gold/mart): kiểm nhất quán với ADR-0004, không để agent chuyển sang Accepted; nhắc Anh giao B và C duyệt trước T25.
4. Sau T22/T23: chọn lại thứ tự mở tồn đọng đóng băng (ưu tiên: bước 4 + PROGRESS, rồi nợ M1), và hỏi hạn nộp.
5. Đề nghị (chưa làm): viết `docs/AGENT_PROTOCOL.md` gom toàn bộ giao thức mục 3 để không phụ thuộc bản tóm tắt này.

## 9. Lỗi đã biết của người viết tài liệu này (để bạn không lặp lại)

- Dòng ADR-004 trong bảng ADR của TASKS.md ghi "chốt trước T25" — sai: Raw/Bronze phải chốt trước T22, Silver trước T25. TASKS.md cần sửa.
- Từng khẳng định control store đã có upsert và psycopg tái sử dụng được — sai (psycopg không có trong `uv.lock`; test T21/T24 dùng `psql` qua `docker compose exec`). ADR-0012 đã dựng lại theo tiêu chí "khớp host", tiêu chí này dẫn tới phương án tốn kém hơn.
- Từng bảo B thêm Silver/Gold vào ADR-0004 — mâu thuẫn TASKS.md (Gold thuộc ADR-005).
- Từng nói bảo vệ nhánh chặn được token ADMIN — thực tế chỉ chặn khi bật "Include administrators".
- Để vòng review chống lộ bí mật chạy 4 vòng với scope creep.
- Mọi con số trong tài liệu này lấy từ báo cáo agent, chưa tự đo lại.

## Phụ lục A — prompt "CHỈNH HƯỚNG T22" đã gửi cho agent coding

```text
CHỈNH HƯỚNG T22 (giao thức v2, T22 thuộc danh sách mục 6.4 của TASKS.md):
Ngữ cảnh: bạn đã bắt đầu theo ADR-0012 (tầng psql trong Dockerfile, upsert_ingest_batch ở hai lớp, tham số JSON). Giữ hướng đó; không đảo sang psycopg trừ khi psql thất bại trên Postgres thật trong image.
1) Chia T22 thành các PR nhỏ theo thứ tự, mỗi PR một reviewer độc lập tối đa một vòng:
   a) T22a: migration 0002 (up và down; down thất bại rõ ràng nếu còn dòng dataset_id NULL), đổi IngestBatchRecord.dataset_id sang str | None, đổi giao diện ControlStore, cả hai hiện thực, store giả và test bị ảnh hưởng (test migration kỳ vọng ["0001"], test tích hợp migrate_down trên DB dùng chung cần DB riêng hoặc dọn dòng của chính nó), viết lại câu có giá trị theo biến JSON (không ghép giá trị vào SQL), đưa tham số qua stdin nếu làm được, test trên Postgres thật trong image gồm giá trị có nháy, ;, \, $$, tiếng Việt, NULL, lỗi giữa transaction phải rollback thật, upsert hai lần cùng khóa; cập nhật compatibility-matrix.
   b) T10-hardening: bộ kiểm T10 không ném ngoại lệ trên record xấu (số nguyên 5000 chữ số, mảng lồng sâu, value null, UTF-8 hỏng); test với các record này.
   c) T22b: n06 stream (Raw và Bronze theo ADR-0004, một foreachBatch, upsert ingest_batches là bước cuối). Kế hoạch phải nói rõ: cách gói n06, contracts và config vào image (bind mount hay COPY), n06 stream chạy ở đâu, vị trí checkpoint. Bài kiểm kill giữa batch rồi chạy lại phải chạy thật trên hạ tầng thật.
   d) T22c: n06 wait-ingestion theo thuật toán mục 9 của ADR-0004, kèm quyết định cách thư mục nguồn của host được thấy từ container.
2) T22a, T22b, T22c: mở PR, KHÔNG merge; chờ chủ repo xác nhận đã đọc mã. T10-hardening theo giao thức thường.
3) Không thêm phụ thuộc ngoài ADR-0012. Báo cáo cuối lượt như giao thức, kèm ghi rõ phần nào chưa chạy trên Postgres, Kafka, MinIO thật.
```

## Phụ lục B — prompt mở khóa đã gửi trước đó (tóm lược)

Chủ repo đã Accept ADR-0004/0012; ghi Q1–Q8 (Q1: dataset_id nullable, migration 0002) vào ADR; mở khóa T22 (không merge, chờ chủ repo đọc) rồi T23 (giao thức thường); được sửa `pyproject.toml`, `uv.lock`, Dockerfile Spark đúng theo ADR-0012; song song ưu tiên thấp soạn Silver của ADR-0004 và ADR-005 (Gold, mart) ở trạng thái Proposed; giữ đóng băng việc phụ cũ.

## Phụ lục C — lệnh kiểm đầu tiên nên chạy (chỉ đọc)

```bash
cd ~/banking
git fetch --all --prune && git log --oneline -15 origin/main
gh pr list --state all --limit 20
sed -n '1,80p' PROGRESS.md
ls docs/adr/ && grep -n "Trạng thái\|Status\|Accepted\|Proposed" docs/adr/*.md | head -40
ls sql/migrations/control/
ls -l scripts/ && file scripts/*.sh   # chẩn đoán Stop hook (CRLF, bit thực thi)
```

# 03 — Decision Log

## 1. Quy ước

- `CONFIRMED`: người dùng đã xác nhận hoặc đặc tả đã duyệt.
- `PROPOSED`: đề xuất của agent, chưa duyệt.
- `SUPERSEDED`: bị thay thế bởi quyết định mới.
- Không đổi trạng thái nếu không có bằng chứng.

## 2. Quyết định đã chốt

### DEC-01 — Storage chính

- **Trạng thái:** CONFIRMED
- **Nội dung:** ClickHouse là storage chính và nguồn dữ liệu phân tích của PTTK. Parquet không phải storage phân tích của PTTK; Parquet chỉ là artifact trao đổi nội bộ/cho Big Data.
- **Nguồn:** chỉ thị người dùng; `docs/ghi_chu_ky_thuat.md` §1.4.
- **Ảnh hưởng:** mọi contract/task.
- **Lưu ý:** mâu thuẫn với `docs/bigdatathuyết minh.docx.md` (Parquet) được ghi nhận, không sửa tài liệu gốc.

### DEC-02 — Phạm vi Task Pack

- **Trạng thái:** CONFIRMED
- **Nội dung:** chỉ lập task cho ingestion, normalization/LOC, Kafka, Spark, metrics, ClickHouse, bugfix classifier, risk dataset/training/inference.
- **Nguồn:** yêu cầu khảo sát.
- **Ảnh hưởng:** loại frontend/API khỏi task.

### DEC-03 — Stage 3

- **Trạng thái:** CONFIRMED
- **Nội dung:** kiểm thử tối ưu, đánh giá chất lượng model, performance test, Test Report thuộc giai đoạn sau. Task hiện tại chỉ cần code có cấu trúc, testable.
- **Nguồn:** yêu cầu khảo sát.
- **Ảnh hưởng:** acceptance không yêu cầu precision@k đạt ngưỡng.

### DEC-04 — Vị trí chuẩn hóa/LOC

- **Trạng thái:** CONFIRMED
- **Nội dung:** chuẩn hóa, làm sạch và LOC reconstruction nằm trong ingestion, chạy trước Kafka.
- **Nguồn:** người dùng xác nhận.
- **Ảnh hưởng:** ING-02; `processing/loc.py`/`cleaning.py` trở thành nguồn logic để chuyển vào ingestion hoặc shared library.
- **Hệ quả:** KFK-01 nhận normalized feed, không cần Spark làm sạch.

### DEC-05 — Định danh repository

- **Trạng thái:** CONFIRMED
- **Nội dung:** `repo_id = owner_name`, ví dụ `sqlite_sqlite`, `godotengine_godot`. Dùng thống nhất cho Parquet partition, Kafka payload, cột `repo` ClickHouse.
- **Nguồn:** người dùng xác nhận; code hiện tại.
- **Thay thế:** mô tả `repo` dạng `owner/name` trong Bảng 2.11 được xem là `SUPERSEDED` cho Task Pack.
- **Ảnh hưởng:** mọi contract.

### DEC-06 — Trường thời gian

- **Trạng thái:** CONFIRMED
- **Nội dung:** `committed_at` là author date, chuẩn hóa UTC; dùng xác định `week_start`. Tên trường giữ `committed_at` theo DDL.
- **Nguồn:** người dùng xác nhận.
- **Ghi chú:** câu hỏi author date vs committer date trong `ghi_chu_ky_thuat.md` §2.2 được giải quyết theo hướng author date cho phạm vi này; committer date không dùng.
- **Ảnh hưởng:** parser, Kafka, metrics, ML.

### DEC-07 — Hai loại event

- **Trạng thái:** CONFIRMED
- **Nội dung:** topic `commits.raw` chứa hai event type:
  - `commit`: metadata commit + subject/body.
  - `file_change`: bản ghi cấp tệp.
- **Nguồn:** người dùng xác nhận.
- **Lý do:** classifier cần commit message; không lặp message trong mỗi file-change event.
- **Ảnh hưởng:** KFK-01, STR-01, ML-01.
- **Chưa chốt:** nơi lưu label `is_bugfix` (GAP-06).

### DEC-08 — Vị trí Task Pack

- **Trạng thái:** CONFIRMED
- **Nội dung:** `docs/agent-tasks/data-pipeline/`.
- **Nguồn:** người dùng xác nhận.

### DEC-09 — Direct sink + hidden Parquet sync

- **Trạng thái:** CONFIRMED
- **Nội dung:**
  - Giữ Spark/ML ghi trực tiếp ClickHouse theo thiết kế §2.3.1/§2.3.3.
  - Bổ sung tool ẩn `tools/ch_sync` đọc Parquet có sẵn hoặc mới tạo, ghi vào ClickHouse cho PTTK.
  - Tool không thay thế direct sink; không tính metric; không import product modules.
- **Nguồn:** người dùng xác nhận (đính chính).
- **Ảnh hưởng:** CH-01, SYNC-01, STR-01, MET-01, ML-04.

### DEC-10 — Shared sink library

- **Trạng thái:** CONFIRMED
- **Nội dung:** direct writer và sync tool dùng chung `storage.clickhouse.sink` với ledger/staging/3 mode.
- **Nguồn:** người dùng yêu cầu xử lý GAP ClickHouse; thiết kế §2.3.3.
- **Ảnh hưởng:** CH-01 sở hữu sink library; các task khác gọi.

### DEC-11 — Parquet mapping/registry

- **Trạng thái:** CONFIRMED
- **Nội dung:** `tools/ch_sync` dùng manifest + registry để ánh xạ Parquet → ClickHouse. Không suy diễn business rule; thiếu cột bắt buộc thì fail; cột optional thiếu ghi NULL.
- **Nguồn:** yêu cầu người dùng + thiết kế mở.
- **Ảnh hưởng:** SYNC-01, contract `parquet-sync-contract`.

### DEC-12 — DDL adjustments

- **Trạng thái:** CONFIRMED
- **Nội dung:**
  - `loc_after`: `Nullable(Int64)`.
  - `is_bugfix`: `Nullable(Bool)`.
  - `churn_rel`, `delete_ratio`, `entropy_norm`: `Nullable(Float64)`.
  - Thêm `repo_week_entropy.entropy_raw` để khớp output processing.
  - `added_lines`, `deleted_lines`: `UInt64`.
  - Thêm partition tháng cho bảng tuần/ngày.
  - Thêm `_sync_ledger` và `*_staging`.
- **Nguồn:** xử lý GAP-09; code hiện tại cho phép NULL/âm.
- **Ảnh hưởng:** CH-01; API phải đọc nullable.

### DEC-13 — MV `daily_activity`

- **Trạng thái:** CONFIRMED (thiết kế)
- **Nội dung:** giữ MV cho append; replace partition thì rebuild `daily_activity` theo tháng từ `file_changes`.
- **Nguồn:** xử lý GAP-08; thiết kế §2.4.2.
- **Chưa kiểm chứng:** hành vi `REPLACE PARTITION` với MV trên ClickHouse 24.3 — Stage 3.

### DEC-14 — Writer serialization/precedence

- **Trạng thái:** CONFIRMED (vận hành)
- **Nội dung:**
  - Một writer tại một thời điểm cho mỗi scope.
  - Sync tool từ chối ghi đè batch có `source_version` mới hơn, trừ `--force`.
  - Ledger kiểm tra batch đang `staging` trên cùng scope.
- **Nguồn:** xử lý GAP-22.
- **Ảnh hưởng:** CH-01, SYNC-01, STR-01.

### DEC-15 — Incremental raw extraction

- **Trạng thái:** CONFIRMED
- **Nội dung:**
  - `history.raw` chỉ do `--mode bootstrap` tạo. `--mode incremental` chỉ ghi delta
    `data/raw/<repo_id>/deltas/<from12>-<to12>.raw` và state atomic
    `extractor.state.json` (`last_commit_hash`, manifest `runs[]`); không sửa
    `history.raw` hay parser checkpoint.
  - Cách phát hiện commit mới: state lưu `tip_hashes` (mọi ref tip đã xử lý) và
    `last_commit_hash` (HEAD của mirror — nhánh mặc định); Git argv
    `git log --all ... --stdin` với các dòng `^<tip>`; đếm bằng
    `git rev-list --all --stdin --count`. `--from-commit` thay tập tip bằng một mốc.
  - Force-push feature branch không kích hoạt rebootstrap; chỉ rewrite nhánh mặc định (mốc
    `last_commit_hash`) mới yêu cầu `--force-full`.
  - Không có commit mới: không tạo raw, status `no_new_commits`, exit `0`.
  - Force-push/rewrite: nếu commit mốc không còn tồn tại hoặc không còn reachable từ ref nào
    (`for-each-ref --contains`), status `rewrite_detected`, exit `1`, không trộn raw.
    Chỉ `--force-full` mới quarantine raw/state/delta cũ và bootstrap lại.
  - Mặc định `--mode bootstrap` để giữ hành vi cũ.
- **Nguồn:** người dùng xác nhận ngày 2026-12-06 (chốt GAP-20 và CLI).
- **Ảnh hưởng:** ING-01; ING-02 phải ghép bootstrap + delta trước khi tính LOC.
- **Chưa xử lý:** cách ING-02/parser tiêu thụ delta → GAP-25.

### DEC-16 — GAP preflight gate

- **Trạng thái:** CONFIRMED
- **Nội dung:**
  - Trước khi code bất kỳ task nào, phải đọc `02-gap-register.md`, `03-decision-log.md`,
    mục `## 13` của task và contract liên quan.
  - Lập GAP Impact Matrix; phân loại `AFFECTED_BLOCKING`, `AFFECTED_NON_BLOCKING`,
    `NOT_APPLICABLE`.
  - Với `AFFECTED_BLOCKING`: dừng phần bị ảnh hưởng, đề xuất 2–3 phương án kèm trade-off,
    ảnh hưởng và recommendation; hỏi người dùng và chờ quyết định.
  - Chỉ sau khi có `DEC-xx` mới được code phần bị ảnh hưởng; cập nhật GAP Register/contract trước.
  - Nếu chưa có quyết định: chỉ làm phần độc lập; task là `BLOCKED` với lý do
    `AWAITING_USER_DECISION` hoặc `PARTIALLY_COMPLETED`.
  - Không dùng `COMPLETED` hoặc `COMPLETED (scoped)` nếu chưa được người dùng duyệt rõ phạm vi.
  - Handoff phải phân biệt: GAP resolved / awaiting decision / accepted as non-blocking.
- **Nguồn:** chỉ thị người dùng 2026-12-06.
- **Ảnh hưởng:** mọi task; `README.md`, `STATUS.md`, `handoffs/TEMPLATE.md`, skill runner.

### DEC-17 — Kafka event envelope

- **Trạng thái:** CONFIRMED
- **Nội dung:** chốt envelope và key của topic `commits.raw` đúng như
  `contracts/kafka-event-contract.md`:
  - Envelope: `event_type`, `event_id`, `schema_version`, `produced_at`, `repo_id`, `payload`.
  - `event_type` ∈ {`commit`, `file_change`}; `schema_version = 1`.
  - Key = `repo_id`; 1 partition cho môi trường dev.
  - `event_id` deterministic: `commit` = `sha256(repo_id + ":" + commit_hash + ":commit")`;
    `file_change` = `sha256(repo_id + ":" + commit_hash + ":" + file_path)`.
  - Không thêm `source`/`ingest_run_id` trong phạm vi hiện tại.
- **Nguồn:** người dùng duyệt lựa chọn "Chốt GAP nhanh + làm CH-01" ngày 2026-12-09
  theo đề xuất trong báo cáo kiểm tra Task Pack.
- **Ảnh hưởng:** KFK-01, STR-01; `kafka-event-contract.md` chuyển từ PROPOSED sang CONFIRMED.
- **Chưa xử lý:** thư viện Kafka client và label transport `is_bugfix` (GAP-06) vẫn để task quyết.

### DEC-18 — Metric edge semantics

- **Trạng thái:** CONFIRMED
- **Nội dung:** chốt các edge case metric theo hành vi hiện tại của `processing/`:
  - **GAP-11:** `churn_rel = NULL` khi `loc_after_week_end` NULL, âm hoặc bằng 0; không thay bằng 0.
  - **GAP-12:** `churn_count` = số commit duy nhất chạm file trong tuần sau khi dedupe
    `(repo, commit_hash, file_path)` (tương đương count row sau dedupe).
  - **GAP-13:** tuần không có churn dương giữ `n_files = 0`, `entropy_raw = NULL`,
    `entropy_norm = NULL`; không tạo giá trị 0 giả.
  - Không lọc hàng `churn_abs = 0` khỏi `file_week`.
- **Nguồn:** người dùng duyệt lựa chọn "Chốt GAP nhanh + làm CH-01" ngày 2026-12-09.
- **Ảnh hưởng:** MET-01, ML-02; `metrics-contract.md`.
- **Chưa xử lý:** `delete_ratio` (GAP-10) vẫn mở; cột giữ `NULL`.

### DEC-19 — Model artifact store và `model_version`

- **Trạng thái:** CONFIRMED
- **Nội dung:**
  - Artifact lưu ngoài ClickHouse, mặc định trên filesystem:
    `data/models/<model_type>/<model_version>/` gồm `artifact.json` + `metadata.json`.
  - `model_type` ∈ {`bugfix_logistic_tfidf`, `risk_logistic`}.
  - `model_version` = `<model_type>-<YYYYMMDD>-<NNN>`, `NNN` tăng đơn điệu trong ngày,
    duy nhất và bất biến; không ghi đè version đã tồn tại.
  - `metadata.json` chứa tối thiểu: `model_type`, `model_version`, `trained_at`,
    `feature_version`, `features`, `train_window`, `threshold`, `artifact_sha256`.
  - Code dùng interface `ModelArtifactStore` với adapter filesystem; không hard-code đường dẫn.
- **Nguồn:** người dùng duyệt lựa chọn "Chốt GAP nhanh + làm CH-01" ngày 2026-12-09.
- **Ảnh hưởng:** ML-01, ML-03, ML-04; `model-contract.md`.
- **Chưa xử lý:** percent-rank (GAP-16), label completeness (GAP-15) vẫn mở.

### DEC-20 — `daily_activity` aggregate state

- **Trạng thái:** CONFIRMED (chấp nhận non-blocking)
- **Nội dung:** giữ DDL baseline `AggregateFunction(uniqExact, String)` cho
  `daily_activity.commits`; đọc bằng `uniqExactMerge(commits)`; `added`/`deleted` đọc bằng
  `sum(...)`. Không đổi sang `uniqExactState`/`uniq` khác trong phạm vi Task Pack.
- **Nguồn:** người dùng duyệt lựa chọn "Chốt GAP nhanh + làm CH-01" ngày 2026-12-09;
  GAP-23 mức NON_BLOCKING.
- **Ảnh hưởng:** CH-01, SYNC-01; `clickhouse-schema-contract.md`.
- **Ghi chú:** hành vi `REPLACE PARTITION` + MV trên ClickHouse 24.3 vẫn để Stage 3 kiểm chứng.

### DEC-21 — Late event/watermark trong STR-01

- **Trạng thái:** CONFIRMED
- **Nội dung:** trong phạm vi STR-01:
  - Không dùng watermark và không finalize tuần.
  - Dedupe trong micro-batch theo khóa `(repo_id, commit_hash, file_path)`;
    ghi `file_changes` bằng sink mode `append_new` (anti-join chống trùng cross-batch).
  - Event trễ có khóa mới vẫn được ghi bình thường; event sửa cùng khóa không được
    cập nhật bởi STR-01.
  - Correction/late-event theo event-time sẽ do bước scoped recompute/upsert về sau
    xử lý; STR-01 không tự chọn watermark.
- **Nguồn:** người dùng chọn "Không watermark; dedupe theo key, late xử lý sau"
  ngày 2026-12-09.
- **Ảnh hưởng:** STR-01; `clickhouse-sink-contract` (dùng `append_new`).
- **GAP-18:** phần STR-01 được xem là resolved; phần finalize metrics/replay vẫn mở
  cho MET-01 và cần quyết định riêng.

### DEC-22 — Mẫu số `delete_ratio`

- **Trạng thái:** CONFIRMED
- **Nội dung:** `delete_ratio(f,w) = sum(deleted_lines) / churn_abs(f,w)` trên cùng grain
  `(repo, week_start, file_path)`, sau dedupe `(repo, commit_hash, file_path)`.
  - `churn_abs = sum(added_lines + deleted_lines)` (đã chốt).
  - `delete_ratio = NULL` khi `churn_abs = 0` hoặc không xác định; không thay NULL bằng 0.
  - Giá trị thuộc `[0, 1]`, đúng quy ước tỷ lệ của DDD §1.2/§1.7.
  - Không lưu tổng `deleted_lines` như cột mới trong `file_week_metrics`; chỉ dùng
    để tính `delete_ratio` ở bước transform.
- **Nguồn:** người dùng chốt ngày 2026-12-11 (chọn phương án A).
- **Ảnh hưởng:** MET-01 (`processing.metrics.attach_delete_ratio`),
  `metrics-contract.md` §3.3; ML-02 không dùng `delete_ratio` làm feature.
- **Thay thế:** đề xuất `deleted/loc_after` trong ghi chú cũ không được chọn vì có thể > 1.

### DEC-23 — Late event/finalize tuần cho MET-01

- **Trạng thái:** CONFIRMED
- **Nội dung:** trong phạm vi MET-01:
  - Không watermark, không đánh dấu "tuần đã đóng".
  - Recompute theo scope `(repo, week_start)` bằng sink mode `replace_scope`;
    late event/correction được xử lý ở lần recompute kế tiếp.
  - Không thêm cột trạng thái tuần; không tự chọn `--lookback-weeks`.
  - Entropy tính lại theo tuần bị ảnh hưởng (mỗi tuần độc lập).
- **Nguồn:** người dùng chốt ngày 2026-12-11 (chọn phương án A).
- **Ảnh hưởng:** MET-01; `metrics-contract.md` §5; `clickhouse-sink-contract` (replace_scope).
- **GAP-18:** phần MET-01 được xem là resolved; STR-01 đã resolved bởi DEC-21.

## 3. Quyết định bị thay thế

| Quyết định | Nội dung cũ | Thay thế bởi | Lý do |
|---|---|---|---|
| Mô tả `repo` dạng `owner/name` (Bảng 2.11) | Tài liệu gốc | DEC-05 | Code/partition/report dùng `owner_name` |
| “Không có sync tool, Spark ghi trực tiếp là đủ” (cách hiểu trước) | Hội thoại trước | DEC-09 | Người dùng yêu cầu thêm tool Parquet → CH |
| “Không cho Spark ghi trực tiếp” (cách hiểu sai) | Hội thoại trước | DEC-09 | Người dùng đính chính |

## 4. Quyết định còn mở

| GAP | Nội dung | Đề xuất hiện tại | Trạng thái |
|---|---|---|---|
| GAP-06 | Label `is_bugfix` | Compacted topic / bảng CH / stream join | UNKNOWN |
| GAP-14 | `recent_bugfix_frequency` | Đếm commit sửa lỗi distinct | PROPOSED |
| GAP-15 | Mẫu thiếu cửa sổ tương lai | Loại mẫu + cờ `label_complete` | PROPOSED |
| GAP-16 | Percent-rank | `(rank-1)/(N-1)`, tie trung bình | PROPOSED |
| GAP-19 | Whitespace/rename | Chưa chọn | UNKNOWN |
| GAP-25 | Cách ING-02 tiêu thụ delta | Ghép bootstrap + delta trước LOC, dùng manifest `runs[]` | UNKNOWN |

## 5. Quy tắc ghi quyết định mới

1. Thêm mục `DEC-xx` với ngày, người chốt, nguồn.
2. Ghi rõ ảnh hưởng contract/task.
3. Cập nhật GAP Register tương ứng.
4. Nếu breaking: nêu migration/compatibility.
5. Không sửa quyết định cũ; đánh dấu `SUPERSEDED`.

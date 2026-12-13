# 02 — GAP Register

## 1. Quy ước

- `CONFIRMED`: đã được người dùng/đặc tả duyệt.
- `PROPOSED`: đề xuất, chưa duyệt.
- `UNKNOWN`: chưa đủ thông tin.
- `CONFLICT`: nguồn mâu thuẫn.
- `DEFERRED`: để Stage 3.

Mức độ:

- `BLOCKING`: không thể hoàn thành đúng task nếu chưa chốt.
- `NON_BLOCKING`: có thể làm phần độc lập hoặc dùng contract tạm.

Không tự hạ trạng thái `OPEN`/`UNKNOWN` thành `CONFIRMED` nếu chưa có quyết định.

**Bắt buộc:** trước khi code, thực hiện GAP preflight theo `DEC-16` và `README.md` §3.3.
GAP `BLOCKING` phải có quyết định hoặc task chỉ được `PARTIALLY_COMPLETED`/`BLOCKED`.

## 2. GAP đã xử lý

| ID | Nội dung | Nguồn | Xử lý | Ảnh hưởng |
|---|---|---|---|---|
| GAP-01 | Parquet vs ClickHouse là storage chính | `bigdatathuyết minh.docx.md`; `Phan_tich_thiet_ke_he_thong.md` §2.4; `ghi_chu_ky_thuat.md` §1.4 | **DEC-01**: ClickHouse là storage phân tích của PTTK; Parquet là artifact trao đổi, không phải storage phân tích | Tất cả task |
| GAP-02 | `repo` là `owner/name` hay `owner_name` | Thiết kế Bảng 2.11; `ingestion/config.py`; report dùng `godotengine_godot` | **DEC-05**: `repo_id = owner_name` | Contract, CH, partition |
| GAP-03 | `committed_at` vs `author_date` | Bảng 2.11; parser `%aI`; `ghi_chu_ky_thuat.md` §2.2 | **DEC-06**: `committed_at` = author date, UTC | Contract, tuần, metrics |
| GAP-04 | Chuẩn hóa/LOC nằm ingestion hay Spark | Thiết kế §2.4.2, §2.5.1; `processing/loc.py`, `cleaning.py` | **DEC-04**: ingestion, trước Kafka | ING-02, KFK-01 |
| GAP-07 | Sink idempotent ClickHouse | `Phan_tich_thiet_ke_he_thong.md` §2.3.3; `ghi_chu_ky_thuat.md` §5.2 | **DEC-09/10**: shared sink + ledger + 3 mode | CH-01, STR-01, SYNC-01, MET-01, ML-04 |
| GAP-08 | MV replay/`daily_activity` | §2.4.2; `test_dedupe.sql`; DB-04 | **DEC-13**: append dùng MV; replace rebuild theo tháng | CH-01, SYNC-01, STR-01 |
| GAP-09 | DDL vs output metrics | `storage/clickhouse/init.sql`; `processing/metrics.py` | **DEC-11/12**: mapping + nullable + DDL sửa | CH-01, MET-01, SYNC-01 |
| GAP-21 | Parquet cũ không có manifest/version | `data/cleaned`, `data/metrics` hiện có | **DEC-11/14**: bắt buộc manifest hoặc `--source-version`; từ chối nếu thiếu | SYNC-01 |
| GAP-22 | Hai writer cùng scope | Direct Spark + sync tool | **DEC-14**: serialize theo scope; `--force`; kiểm tra `source_version` | CH-01, SYNC-01, STR-01 |
| GAP-20 | Incremental extraction/force-push | FR-03; `extractor.py` | **DEC-15**: delta + state; rewrite → fail + `--force-full` | ING-01, ING-02 |
| GAP-05 | Kafka payload/key/envelope | Bảng 2.11; `deploy/README.md`; `kafka-event-contract.md` | **DEC-17**: chốt envelope + `schema_version=1` + key `repo_id` + `event_id` sha256 | KFK-01, STR-01 |
| GAP-11 | `churn_rel` khi `loc_after = 0` | `metrics.py`; `giá trị cần tính.md` | **DEC-18**: giữ NULL khi LOC NULL/âm/0 | MET-01, ML-02 |
| GAP-12 | Đơn vị `churn_count` | `metrics.py`; DDD §9 | **DEC-18**: số commit duy nhất sau dedupe | MET-01, ML-02 |
| GAP-13 | Tuần không churn/`total_churn = 0` | `entropy.py`; `ghi_chu_ky_thuat.md` §5.5 | **DEC-18**: giữ NULL, không thay 0 | MET-01 |
| GAP-17 | Model artifact/version | `ghi_chu_ky_thuat.md` §5.4; DB-02 | **DEC-19**: filesystem `data/models/<model_type>/<model_version>/` + metadata JSON; `model_version=<model_type>-<YYYYMMDD>-<NNN>` | ML-01, ML-03, ML-04 |
| GAP-23 | `daily_activity` aggregate state | DDD DB-04; `init.sql` | **DEC-20**: giữ `AggregateFunction(uniqExact, String)`, đọc `uniqExactMerge` | CH-01, SYNC-01 |
| GAP-10 | Mẫu số `delete_ratio` | `giá trị cần tính.md` §2; DDD §9 | **DEC-22**: `sum(deleted)/churn_abs`, NULL khi churn_abs=0, miền 0–1 | MET-01 |
| GAP-18 | Late event/watermark/đóng tuần | §2.3.2; `ghi_chu_ky_thuat.md` §2 | **DEC-21** (STR-01), **DEC-23** (MET-01), **DEC-28** (ML-04): không watermark, recompute/score scoped | STR-01, MET-01, ML-04 |
| GAP-06 | Nơi lưu/vận chuyển label `is_bugfix` | Thiết kế không có bảng commits | **DEC-24**: `ML-01` xuất Parquet `data/labels/commit_labels`; `ML-02`/`ML-04` dùng `coalesce(file_changes.is_bugfix, commit_labels.is_bugfix)`; không sửa DDL CH | ML-01, ML-02, ML-04 |
| GAP-14 | Cách đếm `recent_bugfix_frequency` | `giá trị cần tính.md` §12 | **DEC-25**: `COUNT(DISTINCT commit_hash)` trong `[W-4, W-1]`, hỗ trợ `count_mode` cấu hình | ML-02, ML-04 |
| GAP-15 | Mẫu thiếu cửa sổ tương lai 4 tuần | `giá trị cần tính.md` §13 | **DEC-26**: giữ mẫu trong dataset với `label_complete=false`, `label=NULL`; `ML-03` lọc `label_complete=true` | ML-02, ML-03 |
| GAP-16 | Percent-rank tie/repo nhỏ/inference | `giá trị cần tính.md` §14 | **DEC-27**: theo `(repo, week_start)` trên giá trị `NOT NULL`, mặc định `average`, `N<=1 → 0.0`; skip dòng thiếu feature ở `ML-03/04` | ML-02, ML-03, ML-04 |
| GAP-19 | Whitespace-only và rename | FR-04; `cleaning.py`; `extractor.py` | **DEC-29**: giữ `--no-renames` + lọc `0/0` cho phạm vi hiện tại; mở rộng diff/rename `DEFERRED` sang Stage 3 | ING-02 |
| GAP-25 | Cách tiêu thụ delta incremental | DEC-15; parser checkpoint | **DEC-29**: `ING-02` đọc `extractor.state.json`, parse delta ra thư mục riêng, union với bootstrap trước khi tính LOC | ING-02 |

## 3. GAP còn mở

| ID | Nội dung | Nguồn | Ảnh hưởng task | Mức độ | Câu hỏi cần chốt | Phần độc lập có thể làm |
|---|---|---|---|---|---|---|
| GAP-24 | Spark runtime/compose | `deploy/docker-compose.yml` | Stage 3 | DEFERRED | Spark local hay container? | Chạy local theo `processing/spark.py` |

## 4. GAP chi tiết

### GAP-05 — Kafka event envelope

**Bằng chứng:** Bảng 2.11 mô tả trường file-change; `deploy/README.md` đã có topic `commits.raw`.

**Trạng thái:** **RESOLVED** bởi **DEC-17** (2026-12-09).

**Chốt:** dùng đúng envelope trong `contracts/kafka-event-contract.md`; không thêm
`source`/`ingest_run_id` trong phạm vi hiện tại. Thư viện Kafka client vẫn do KFK-01 chọn.

### GAP-06 — Label `is_bugfix`

**Bằng chứng:** `commits` Parquet có `subject`/`body`; `file_changes` không có message; thiết kế không có bảng commits trong ClickHouse. Hai event type đã chốt (DEC-07).

**Trạng thái:** **RESOLVED** bởi **DEC-24** (2026-12-12). `ML-01` xuất Parquet `data/labels/commit_labels`; `ML-02`/`ML-04` dùng `coalesce(file_changes.is_bugfix, commit_labels.is_bugfix)`; không sửa DDL ClickHouse.

### GAP-10..13 — Metric edge semantics

**Bằng chứng:** `processing/metrics.py`, `entropy.py` có hành vi hiện tại nhưng chưa được người dùng chốt; `giá trị cần tính.md` và `ghi_chu_ky_thuat.md` §5.5 ghi rõ còn mở.

**Đã chốt (DEC-18, 2026-12-09):** GAP-11 (`churn_rel=NULL` khi LOC NULL/âm/0), GAP-12
(`churn_count` = số commit duy nhất sau dedupe), GAP-13 (tuần không churn giữ NULL).

**Đã chốt GAP-10 (DEC-22, 2026-12-11):** `delete_ratio = sum(deleted_lines)/churn_abs`
trên grain file-week; `NULL` khi `churn_abs=0`; miền 0–1.

### GAP-14..16 — Risk dataset/percent rank

**Bằng chứng:** `giá trị cần tính.md` §12–14.

**Trạng thái:** **RESOLVED** bởi **DEC-25, DEC-26, DEC-27** (2026-12-12). Đã chốt đếm distinct commits (`GAP-14`), giữ dòng `label_complete=false` với `label=NULL` và lọc khi train (`GAP-15`), và `percent_rank` theo `(repo, week_start)` trên giá trị `NOT NULL` (`GAP-16`).

### GAP-17 — Model artifact

**Bằng chứng:** `ghi_chu_ky_thuat.md` §5.4; DDD DB-02.

**Trạng thái:** **RESOLVED** bởi **DEC-19** (2026-12-09).

**Chốt:** filesystem `data/models/<model_type>/<model_version>/` (`artifact.json` +
`metadata.json`); `model_version = <model_type>-<YYYYMMDD>-<NNN>`, duy nhất và bất biến;
code dùng interface `ModelArtifactStore` với adapter filesystem. Không lưu artifact trong ClickHouse.

### GAP-18 — Late event/watermark

**Bằng chứng:** Thiết kế §2.3.2; `ghi_chu_ky_thuat.md` §2.1–2.2.

**Trạng thái:** **RESOLVED toàn phần** bởi **DEC-21** (STR-01), **DEC-23** (MET-01), và **DEC-28** (ML-04, 2026-12-12). Không watermark, không đóng tuần cứng; xử lý late event bằng recompute/rescore scoped với `replace_scope`.

### GAP-19 — Whitespace/rename

**Bằng chứng:** `extractor.py` dùng `--no-renames`; `cleaning.py` chỉ loại 0/0; FR-04 yêu cầu cả hai.

**Trạng thái:** **RESOLVED** cho phạm vi hiện tại bởi **DEC-29** (2026-12-12): giữ `--no-renames` và lọc `0/0`; phần diff whitespace-only và gộp rename `DEFERRED` sang Stage 3.

### GAP-20 — Incremental extraction

**Bằng chứng:** `extractor.py` chạy `git log --all` toàn bộ; parser checkpoint chỉ resume cùng raw fingerprint.

**Xử lý:** **DEC-15** — delta raw + state atomic; rewrite → `rewrite_detected` và yêu cầu `--force-full`; không sửa parser.

### GAP-25 — Tiêu thụ delta incremental

**Bằng chứng:** parser khóa checkpoint theo `raw_path + size + SHA-256`; delta mới không thể resume checkpoint của `history.raw`. ING-02 §11 yêu cầu "nếu incremental, phải ghép được lịch sử cũ".

**Trạng thái:** **RESOLVED** bởi **DEC-29** (2026-12-12): `ING-02` đọc `extractor.state.json`, parse delta ra thư mục riêng theo `run_id`, union với bootstrap Parquet và dedupe trước khi tính LOC.

## 5. Quy tắc cập nhật

- GAP mới phải có ID, nguồn, task ảnh hưởng, mức độ, câu hỏi, phần độc lập.
- Khi GAP được chốt: cập nhật `03-decision-log.md`, đổi trạng thái tại đây, cập nhật contract/task liên quan.
- Không xóa GAP đã đóng; giữ lịch sử.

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
| GAP-18 | Late event/watermark/đóng tuần | §2.3.2; `ghi_chu_ky_thuat.md` §2 | **DEC-21** (STR-01), **DEC-23** (MET-01): không watermark, recompute scoped | STR-01, MET-01 |

## 3. GAP còn mở

| ID | Nội dung | Nguồn | Ảnh hưởng task | Mức độ | Câu hỏi cần chốt | Phần độc lập có thể làm |
|---|---|---|---|---|---|---|
| GAP-06 | Nơi lưu/vận chuyển label `is_bugfix` | Thiết kế không có bảng commits; hai event type | KFK-01, STR-01, ML-01, ML-02 | BLOCKING | Compacted topic `commit_labels`, bảng CH mới, hay stream-stream join? | Classifier training; STR-01 ghi `is_bugfix` NULL |
| GAP-14 | Cách đếm `recent_bugfix_frequency` | `giá trị cần tính.md` §12 | ML-02 | BLOCKING | Số commit sửa lỗi khác nhau hay số lần tệp bị chạm? | Feature window/tính theo contract |
| GAP-15 | Mẫu thiếu cửa sổ tương lai 4 tuần | `giá trị cần tính.md` §13 | ML-02 | BLOCKING | Loại mẫu hay gán nhãn 0? | Có cờ `label_complete` |
| GAP-16 | Percent-rank tie/repo nhỏ/inference | `giá trị cần tính.md` §14 | ML-02, ML-04 | BLOCKING | `(rank-1)/(N-1)`, average/max rank? N=1? Phân phối lúc inference? | Hàm percent-rank có test |
| GAP-19 | Whitespace-only và rename | FR-04; `cleaning.py`; `extractor.py` | ING-02 | BLOCKING | Cách phát hiện whitespace? Gộp rename theo path nào? | Các filter hiện có |
| GAP-24 | Spark runtime/compose | `deploy/docker-compose.yml` | Stage 3 | DEFERRED | Spark local hay container? | Chạy local theo `processing/spark.py` |
| GAP-25 | Cách tiêu thụ delta incremental | DEC-15; parser checkpoint; ING-02 §11 | ING-02 | BLOCKING | ING-02 tự ghép bootstrap Parquet + delta raw, hay parse delta với checkpoint/output root riêng rồi merge dataset? | ING-01 đã phát delta + manifest `runs[]` đúng format; ING-02 đọc `extractor.state.json` |

## 4. GAP chi tiết

### GAP-05 — Kafka event envelope

**Bằng chứng:** Bảng 2.11 mô tả trường file-change; `deploy/README.md` đã có topic `commits.raw`.

**Trạng thái:** **RESOLVED** bởi **DEC-17** (2026-12-09).

**Chốt:** dùng đúng envelope trong `contracts/kafka-event-contract.md`; không thêm
`source`/`ingest_run_id` trong phạm vi hiện tại. Thư viện Kafka client vẫn do KFK-01 chọn.

### GAP-06 — Label `is_bugfix`

**Bằng chứng:** `commits` Parquet có `subject`/`body`; `file_changes` không có message; thiết kế không có bảng commits trong ClickHouse. Hai event type đã chốt (DEC-07).

**Ảnh hưởng:** ML-01, ML-02, STR-01.

**Đề xuất (PROPOSED):**

- ML-01 huấn luyện classifier, phát artifact + interface `classify(commit_message)`.
- Một trong ba hướng:
  1. Compacted topic `commit_labels` key `commit_hash`; STR-01 lookup/join.
  2. Bảng `commit_labels` trong ClickHouse (thêm DDL).
  3. Stream-stream join commit/file + model UDF, không lưu label.
- Chưa chọn. STR-01 ghi `is_bugfix = NULL` nếu chưa có label; `file_changes.is_bugfix` nullable.

### GAP-10..13 — Metric edge semantics

**Bằng chứng:** `processing/metrics.py`, `entropy.py` có hành vi hiện tại nhưng chưa được người dùng chốt; `giá trị cần tính.md` và `ghi_chu_ky_thuat.md` §5.5 ghi rõ còn mở.

**Đã chốt (DEC-18, 2026-12-09):** GAP-11 (`churn_rel=NULL` khi LOC NULL/âm/0), GAP-12
(`churn_count` = số commit duy nhất sau dedupe), GAP-13 (tuần không churn giữ NULL).

**Đã chốt GAP-10 (DEC-22, 2026-12-11):** `delete_ratio = sum(deleted_lines)/churn_abs`
trên grain file-week; `NULL` khi `churn_abs=0`; miền 0–1.

### GAP-14..16 — Risk dataset/percent rank

**Bằng chứng:** `giá trị cần tính.md` §12–14.

**Nguyên tắc:** ML-02/ML-04 phải có hàm percent-rank có test; không tự chọn tie/small-N. Có thể dùng cấu hình `tie_policy` với giá trị mặc định `PROPOSED` và ghi rõ.

### GAP-17 — Model artifact

**Bằng chứng:** `ghi_chu_ky_thuat.md` §5.4; DDD DB-02.

**Trạng thái:** **RESOLVED** bởi **DEC-19** (2026-12-09).

**Chốt:** filesystem `data/models/<model_type>/<model_version>/` (`artifact.json` +
`metadata.json`); `model_version = <model_type>-<YYYYMMDD>-<NNN>`, duy nhất và bất biến;
code dùng interface `ModelArtifactStore` với adapter filesystem. Không lưu artifact trong ClickHouse.

### GAP-18 — Late event/watermark

**Bằng chứng:** Thiết kế §2.3.2; `ghi_chu_ky_thuat.md` §2.1–2.2.

**Đã chốt cho STR-01 (DEC-21, 2026-12-09):** không watermark, không finalize tuần;
dedupe theo khóa + sink `append_new`; late/correction xử lý bằng scoped recompute/upsert sau.

**Đã chốt cho MET-01 (DEC-23, 2026-12-11):** không watermark, không finalize tuần;
recompute theo scope `(repo, week_start)` bằng `replace_scope`; late event xử lý ở lần
recompute sau. Không thêm cột trạng thái tuần.

### GAP-19 — Whitespace/rename

**Bằng chứng:** `extractor.py` dùng `--no-renames`; `cleaning.py` chỉ loại 0/0; FR-04 yêu cầu cả hai.

**Nguyên tắc:** ING-02 phải có test cho hai trường hợp; nếu chưa chốt cách xử lý, ghi `UNRESOLVED` và không tuyên bố FR-04 hoàn tất.

**Hiện trạng (ING-02, 2026-12-06):** đã port filter hiện có và giữ `--no-renames` (rename = xóa + thêm);
whitespace-only và gộp rename vẫn `UNRESOLVED`.

### GAP-20 — Incremental extraction

**Bằng chứng:** `extractor.py` chạy `git log --all` toàn bộ; parser checkpoint chỉ resume cùng raw fingerprint.

**Xử lý:** **DEC-15** — delta raw + state atomic; rewrite → `rewrite_detected` và yêu cầu `--force-full`; không sửa parser.

### GAP-25 — Tiêu thụ delta incremental

**Bằng chứng:** parser khóa checkpoint theo `raw_path + size + SHA-256`; delta mới không thể resume checkpoint của `history.raw`. ING-02 §11 yêu cầu "nếu incremental, phải ghép được lịch sử cũ".

**Ảnh hưởng:** ING-02.

**Đề xuất (PROPOSED, chưa chốt):** ING-02 đọc `extractor.state.json`, xử lý `history.raw` + các delta theo `runs[]` trước khi tính LOC; hoặc parse delta với checkpoint/output root riêng rồi merge fragment. Không chọn thay người dùng.

**Phần độc lập:** ING-01 phát delta đúng format raw và manifest đầy đủ.

**Hiện trạng (ING-02, 2026-12-06):** pipeline chỉ đọc parser Parquet hiện có trong `data/parquet`;
chưa có đường parse/ghép delta, nên commit incremental chưa vào normalized feed.

## 5. Quy tắc cập nhật

- GAP mới phải có ID, nguồn, task ảnh hưởng, mức độ, câu hỏi, phần độc lập.
- Khi GAP được chốt: cập nhật `03-decision-log.md`, đổi trạng thái tại đây, cập nhật contract/task liên quan.
- Không xóa GAP đã đóng; giữ lịch sử.

# 01 — Current State and Architecture

## 1. Phương pháp khảo sát

- Khảo sát ngày 2026-12-04.
- Tiến độ triển khai sau khảo sát: xem `STATUS.md` (ING-01 đã xong, ING-02 một phần).
- Đọc source, config, DDL, README, tài liệu thiết kế.
- Không chạy test, không chạy Docker, không migration, không ingest dữ liệu.
- Mọi kết luận dưới đây dựa trên bằng chứng file/symbol; không dựa vào tên module.

## 2. Current State Analysis

| Component | Designed | Implemented | Evidence | Missing / Conflict |
|---|---|---|---|---|
| Cấu hình repository | Đọc `owner/name`, bật/tắt repo | `IMPLEMENTED` | `config/repos.yaml`; `ingestion/config.py` (`load_config`, `repo_id_for`) | Tài liệu ghi `repo` dạng `owner/name`; code dùng `owner_name` |
| Clone/fetch mirror | Clone lần đầu, fetch định kỳ | `IMPLEMENTED` | `ingestion/scripts/clone_repos.py` | Chưa có lịch chạy; chưa xử lý force-push |
| Trích xuất raw log | `git log --numstat`, chỉ commit mới | `PARTIAL` | `ingestion/extractor.py` (`build_git_command`), `ingestion/scripts/extract_commits.py` | Mỗi lần chạy vẫn đọc toàn bộ `git log --all`; chưa incremental |
| Parser raw → Parquet | Parse streaming, partition tuần, checkpoint | `IMPLEMENTED` | `ingestion/scripts/parser/` (`runner.rs`, `schema.rs`, `checkpoint.rs`) | `loc_after`, `is_bugfix`, `churn_type` luôn NULL |
| Chuẩn hóa path | Trim, bỏ `./`, gộp `/` | `IMPLEMENTED` | `processing/path_rules.py` (`normalize_file_path`) | Chưa gộp rename về một path |
| Lọc nhiễu | Binary, whitespace-only, merge, generated, bot | `PARTIAL` | `processing/cleaning.py`; `config/cleaning_rules.yaml` | Binary/0-line/merge/bot/generated/date có; whitespace-only và rename chưa |
| LOC reconstruction | First-parent, theo thứ tự Git | `IMPLEMENTED` (batch) | `processing/loc.py` (`build_loc`, `_number_forest`) | Chưa chạy trước Kafka; chưa nằm trong ingestion |
| Kafka producer | Mỗi file-change là JSON có `schema_version` | `NOT_IMPLEMENTED` | Không có module producer/dependency Kafka client | `deploy/README.md` đã đặt tên topic `commits.raw` |
| Kafka hạ tầng | Kafka KRaft 1 node | `PARTIAL` | `deploy/docker-compose.yml`; `deploy/README.md` | Chưa có topic/key/schema trong code |
| Spark Structured Streaming | Đọc Kafka, dedupe, metrics | `NOT_IMPLEMENTED` | `processing/README.md` ghi rõ chỉ có batch | Không có checkpoint streaming, watermark, Kafka source |
| Churn/Entropy | `file_week`, `repo_week_entropy` | `IMPLEMENTED` (batch) | `processing/metrics.py`, `processing/entropy.py`, `processing/build_metrics.py` | Chưa ghi ClickHouse; `delete_ratio` chưa có; output giàu hơn DDL |
| ClickHouse DDL | 5 bảng + MV | `PARTIAL` | `storage/clickhouse/init.sql`; `storage/clickhouse/test_dedupe.sql` | Chưa mount `init.sql`; chưa có writer; kiểu nullable lệch processing |
| ClickHouse sink | Ghi idempotent, không cộng lặp MV | `NOT_IMPLEMENTED` | Không có loader/writer | GAP-07/08; xử lý bởi DEC-09..14 |
| Parquet → ClickHouse | Đồng bộ dữ liệu Parquet cho PTTK | `NOT_IMPLEMENTED` | Không có `tools/ch_sync` | Thiết kế mới DEC-09..11 |
| `daily_activity` MV | Tổng hợp ngày/tác giả | `PARTIAL` | `init.sql`; `test_dedupe.sql` | DB-04 aggregate state chưa chốt; replay chưa an toàn |
| Bugfix classifier | NLP/ML từ commit message | `NOT_IMPLEMENTED` | Không có code; parser có `subject`/`body` trong `commits` | Chưa có nơi lưu label/transport |
| Risk features/label | 5 features, label 4 tuần | `NOT_IMPLEMENTED` | Không có code | GAP-14..16 |
| Risk training | Logistic Regression MLlib | `NOT_IMPLEMENTED` | Không có code/artifact | GAP-17 |
| Risk inference | Score + `file_week_risk` | `NOT_IMPLEMENTED` | Không có code | GAP-16..18 |
| API | `/risk-ranking`, `/entropy`, `/health` | `PARTIAL` | `api/app/main.py` chỉ có `/health` | Ngoài phạm vi Task Pack |
| Frontend | Dashboard React | `NOT_IMPLEMENTED` | `frontend/src/App.tsx` scaffold | Ngoài phạm vi |
| Deploy | Compose profile core/streaming | `PARTIAL` | `deploy/docker-compose.yml` | Chưa có Spark service; `init.sql` chưa mount |
| Test | Unit/integration cho batch | `IMPLEMENTED` (batch) | `tests/processing/*`, `tests/integration/*` | Không có test Kafka/CH/ML; không chạy trong task khảo sát |

### 2.1. Phân loại

- `IMPLEMENTED`: có code thực hiện chức năng.
- `PARTIAL`: có một phần, chưa đủ phạm vi/độ tin cậy.
- `NOT_IMPLEMENTED`: không tìm thấy implementation.
- `UNKNOWN`: chưa đủ bằng chứng.
- `CONFLICT`: source và tài liệu không thống nhất.

## 3. Luồng dữ liệu

### 3.1. Luồng hiện tại (as-built)

```text
config/repos.yaml
  → ingestion/scripts/clone_repos.py
  → data/repos/<name>/ (bare mirror)
  → ingestion/scripts/extract_commits.py + extractor.py
  → data/raw/<repo_id>/history.raw
  → ingestion/scripts/parser (Rust)
  → data/parquet/repo=<repo_id>/year=YYYY/week_start=YYYY-MM-DD/{commits,file_changes}
  → processing/loc.py
  → data/loc/
  → processing/cleaning.py
  → data/cleaned/{file_changes,commits}/
  → processing/build_metrics.py
  → data/metrics/{file_week,repo_week_entropy}/
  → processing/report_data.py
  → data/reports/
```

Không có Kafka, Spark Streaming, ClickHouse writer, ML trong luồng này.

### 3.2. Luồng đích (theo Task Pack)

```text
Git
  → Ingestion:
      clone/fetch → raw log → parse → normalize/LOC/clean
  → Kafka `commits.raw`:
      event `commit`
      event `file_change`
  → Spark Structured Streaming:
      parse/validate/dedupe
      → ClickHouse `file_changes` (direct sink)
      → metrics/entropy
      → ML label/features/score
      → ClickHouse `file_week_metrics`, `repo_week_entropy`, `file_week_risk`
  → ClickHouse:
      MV `daily_activity`
  → API/dashboard (ngoài phạm vi)
```

Đường bổ sung:

```text
Parquet có sẵn/mới tạo (data/cleaned, data/metrics, Big Data export)
  → tools/ch_sync
  → ClickHouse (cùng sink library/ledger)
```

### 3.3. Phân biệt các luồng

| Luồng | Kích hoạt | Đặc điểm |
|---|---|---|
| Bootstrap | Lần đầu / repo mới | Toàn bộ lịch sử; có thể dùng sync tool từ Parquet |
| Incremental | `git fetch` có commit mới | Chỉ commit mới; ưu tiên Spark direct |
| Batch training | Theo lịch/chủ động | Đọc metrics/labels; tạo artifact |
| Inference | Sau training hoặc streaming | Score tuần; ghi `file_week_risk` |
| Backfill | Sửa dữ liệu/rebuild | Sync tool hoặc scoped recompute; `--force` |

## 4. Ranh giới module

| Module | Trách nhiệm | Không làm |
|---|---|---|
| `ingestion/` | Git, raw log, parser, normalize/LOC/clean trước Kafka | Không tính churn/entropy/risk |
| `processing/` | Transform Spark: metrics, entropy, ML features/training | Không đọc Git, không tự quyết định sink |
| `storage/clickhouse/` | DDL, schema contract, sink library, staging/ledger | Không chứa business metric |
| `tools/ch_sync/` | Parquet → ClickHouse, manifest/registry | Không tính metric, không import product modules |
| `api/` | Đọc ClickHouse | Không ghi, không tính lại metric |
| `deploy/` | Hạ tầng Docker Compose | Không chứa logic pipeline |

## 5. Xung đột và lưu ý

1. **Parquet vs ClickHouse:** `docs/bigdatathuyết minh.docx.md` mô tả Parquet là storage; `docs/Phan_tich_thiet_ke_he_thong.md` và `ghi_chu_ky_thuat.md` chốt ClickHouse cho PTTK. DEC-01 xử lý phạm vi Task Pack; tài liệu gốc không sửa.
2. **`repo`:** thiết kế ghi `owner/name`; code/partition/report dùng `owner_name`. DEC-05 chốt `repo_id = owner_name`.
3. **Thời gian:** thiết kế dùng `committed_at`; parser dùng `author_date` (`%aI`). DEC-06 chốt `committed_at` = author date.
4. **Merge commit:** `ingestion/README.md` mô tả `--no-merges --find-renames`; `extractor.py` thực tế dùng `--diff-merges=first-parent --no-renames`.
5. **Rename:** `--no-renames` biến rename thành xóa + thêm; yêu cầu “gộp tệp đổi tên về một đường dẫn” chưa được implement.
6. **Whitespace-only:** `cleaning.py` chỉ loại `added=0 & deleted=0`; chưa phát hiện thay đổi chỉ khoảng trắng.
7. **DDL vs output:** `file_week_metrics` thiếu `loc_after_week_end`, `loc_valid`, `last_commit_hash`; DDL có `delete_ratio` nhưng processing chưa tính; `churn_rel` nullable vs `Float64` non-null.
8. **Binary:** parser dùng NULL cho `added_lines`/`deleted_lines`; DDL khai báo `UInt32` non-null. Cleaning loại binary trước khi ghi, nhưng contract cần rõ.
9. **`daily_activity`:** DDL dùng `AggregateFunction(uniqExact)`; đọc phải `uniqExactMerge`; DB-04 chưa chốt kiểu state.
10. **Deploy:** `init.sql` không được mount trong compose; Spark chưa có service.

## 6. Evidence Index

| Bằng chứng | Vị trí |
|---|---|
| Repo config, `repo_id` | `config/repos.yaml`; `ingestion/config.py` |
| Clone/fetch | `ingestion/scripts/clone_repos.py` |
| Raw Git argv | `ingestion/extractor.py` (`build_git_command`) |
| Parser schema/checkpoint | `ingestion/scripts/parser/src/schema.rs`, `runner.rs`, `checkpoint.rs` |
| Parser README | `ingestion/scripts/parser/README.md` |
| Cleaning rules | `processing/cleaning.py`; `config/cleaning_rules.yaml` |
| Path normalization | `processing/path_rules.py` |
| LOC | `processing/loc.py` |
| Metrics | `processing/metrics.py` |
| Entropy | `processing/entropy.py` |
| Batch metrics runner | `processing/build_metrics.py` |
| Spark factory | `processing/spark.py` |
| ClickHouse DDL | `storage/clickhouse/init.sql` |
| Dedupe/MV test | `storage/clickhouse/test_dedupe.sql` |
| API health | `api/app/main.py` |
| Compose | `deploy/docker-compose.yml`, `deploy/README.md` |
| Design docs | `docs/Phan_tich_thiet_ke_he_thong.md`, `docs/DDD.md`, `docs/giá trị cần tính.md`, `docs/ghi_chu_ky_thuat.md` |

## 7. Điều Task Pack không khẳng định

- Không khẳng định Spark streaming/ML/ClickHouse writer đã có.
- Không khẳng định số test hiện tại pass; không chạy test trong task khảo sát.
- Không khẳng định `REPLACE PARTITION`/MV hoạt động đúng trên ClickHouse 24.3; cần kiểm chứng Stage 3.
- Không khẳng định pipeline hiện tại đáp ứng NFR về độ trễ/hiệu năng.

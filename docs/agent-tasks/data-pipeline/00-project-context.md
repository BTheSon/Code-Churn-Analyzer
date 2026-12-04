# 00 — Project Context

## 1. Mục tiêu hệ thống

Code Churn Analyzer phân tích lịch sử Git của các repository công khai để:

- Đo biến động mã nguồn theo tệp và theo tuần: Code Churn tuyệt đối/tương đối, tần suất churn, số tác giả, đóng góp Entropy.
- Tính Entropy chuẩn hóa theo repository/tuần.
- Phân loại commit sửa lỗi (`is_bugfix`) bằng NLP/ML.
- Xếp hạng rủi ro tệp theo tuần bằng hồi quy logistic.
- Lưu kết quả vào ClickHouse để API/dashboard đọc.

## 2. Phạm vi hiện tại

Task Pack chỉ bao phủ:

- Repository acquisition và Git ingestion.
- Chuẩn hóa, làm sạch, LOC reconstruction.
- Kafka producer + event contract.
- Spark Structured Streaming.
- ClickHouse schema, sink idempotent, tool ẩn Parquet → ClickHouse.
- Churn/Entropy.
- Bugfix classifier.
- Risk dataset/training/inference.

Không bao phủ: frontend, dashboard, backend API (trừ contract dữ liệu), Stage 3 validation/performance.

## 3. Kiến trúc đích

### 3.1. Luồng chính

```text
Git repository
  → Ingestion (clone/fetch, raw log, parse, normalize, LOC, clean)
  → Kafka topic commits.raw
  → Spark Structured Streaming
      → file_changes
      → Churn/Entropy
      → ML features/labels
      → risk scoring
  → ClickHouse
  → API (ngoài phạm vi Task Pack)
```

### 3.2. Hai dự án dùng chung dữ liệu

- **PTTK (đồ án CNPM):** dùng ClickHouse làm kho phân tích và phục vụ API/dashboard.
- **Big Data:** dùng Parquet và các kỹ thuật phân tích dữ liệu lớn; không bắt buộc dùng ClickHouse.
- Hai dự án liên kết qua:
  1. Hợp đồng dữ liệu chuẩn hóa dùng chung.
  2. Worker/tool đồng bộ độc lập, nằm ngoài kiến trúc sản phẩm của cả hai.

Trong Task Pack này:

- Đường trực tiếp `Spark → ClickHouse` vẫn hợp lệ theo thiết kế.
- `tools/ch_sync` là tool ẩn bổ sung: đọc Parquet có sẵn hoặc mới tạo, ghi vào ClickHouse cho PTTK dùng.
- Tool này không tính metric, không thay thế Spark direct writer, không được import bởi `ingestion`, `processing`, `api`.
- Parquet là **artifact trao đổi nội bộ**, không phải storage phân tích của PTTK.

## 4. Hiện trạng cần biết

- Code hiện tại là **pipeline batch Parquet**, chưa có Kafka producer, Spark Structured Streaming, ClickHouse writer, ML pipeline.
- `ingestion/` đã có clone/fetch mirror, extract raw log, Rust parser và checkpoint.
- `processing/` đã có LOC, cleaning, metrics, entropy, report, benchmark trên Parquet.
- `storage/clickhouse/init.sql` có DDL 5 bảng + MV, chưa có loader.
- `api/` chỉ có `/health`.
- `frontend/` là scaffold.
- `deploy/docker-compose.yml` chỉ có Kafka và ClickHouse; Spark chưa có trong compose.

Chi tiết và bằng chứng: `01-current-state-and-architecture.md`.

## 5. Quyết định đã chốt

| ID | Nội dung |
|---|---|
| DEC-01 | ClickHouse là storage chính/phân tích; Parquet không phải storage phân tích của PTTK. |
| DEC-02 | Phạm vi Task Pack: pipeline + ML; không frontend/API. |
| DEC-03 | Kiểm thử tối ưu/đánh giá chất lượng thuộc Stage 3. |
| DEC-04 | Chuẩn hóa + LOC nằm trong ingestion, trước Kafka. |
| DEC-05 | `repo_id = owner_name`, ví dụ `sqlite_sqlite`. |
| DEC-06 | `committed_at` = author date, UTC. |
| DEC-07 | Hai event type trên topic `commits.raw`: `commit` và `file_change`. |
| DEC-08 | Task Pack đặt tại `docs/agent-tasks/data-pipeline/`. |
| DEC-09 | Giữ Spark ghi trực tiếp ClickHouse; thêm tool ẩn `tools/ch_sync` cho Parquet → ClickHouse. |
| DEC-10 | Dùng chung sink library + ledger + 3 mode ghi cho cả direct writer và sync tool. |
| DEC-11 | Sync tool ánh xạ Parquet qua registry; không chứa business logic. |
| DEC-12 | DDL điều chỉnh nullable/kiểu/partition/staging/ledger. |
| DEC-13 | MV `daily_activity` giữ cho append; replace thì rebuild theo tháng. |
| DEC-14 | Một writer tại một thời điểm cho mỗi scope; `source_version` chống ghi đè cũ. |

Chi tiết: `03-decision-log.md`.

## 6. Thuật ngữ

| Thuật ngữ | Nghĩa trong Task Pack |
|---|---|
| `repo_id` | Định danh repository dạng `owner_name`, lấy từ `clone_url`. |
| `committed_at` | Thời điểm commit dùng xác định tuần; nguồn hiện tại là author date. |
| `week_start` | Thứ Hai của tuần chứa `committed_at`, UTC. |
| `file_change` | Một tệp bị thay đổi trong một commit; khóa `(repo_id, commit_hash, file_path)`. |
| `loc_after` | LOC sau commit, tính theo first-parent; có thể NULL/âm khi dữ liệu không nhất quán. |
| `is_bugfix` | Nhãn proxy từ classifier commit message; không phải ground truth. |
| `file_week` | Tổng hợp `(repo_id, week_start, file_path)`. |
| `repo_week_entropy` | Tổng hợp `(repo_id, week_start)`. |
| Computed batch | Tập dữ liệu đã tính + manifest, dùng cho sync/Parquet. |
| Sink | Lớp ghi idempotent vào ClickHouse. |
| Sync tool | `tools/ch_sync`, đọc Parquet và gọi sink. |
| Stage 3 | Giai đoạn kiểm thử/tối ưu/đánh giá sau triển khai. |

## 7. Điều không được tự suy diễn

- Không mặc định Kafka/Spark streaming/ML/ClickHouse writer đã tồn tại.
- Không đổi `repo_id` sang `owner/name` khi chưa có quyết định mới.
- Không đổi `committed_at` sang committer date khi chưa có quyết định.
- Không thay NULL bằng 0 cho `churn_rel`, `entropy_norm`, `entropy_contrib`, `delete_ratio` khi chưa chốt.
- Không tự định nghĩa `delete_ratio`, `churn_count`, `recent_bugfix_frequency`, percent-rank tie, label window.
- Không tuyên bố exactly-once end-to-end.
- Không coi `ReplacingMergeTree` là unique constraint tức thời.
- Không coi MV là an toàn khi replay nếu chưa có cơ chế rebuild.
- Không sửa tài liệu thiết kế gốc trong Task Pack này.

## 8. Tài liệu gốc cần tham chiếu

- `docs/Phan_tich_thiet_ke_he_thong.md` — SRS/kiến trúc/CSDL.
- `docs/bigdatathuyết minh.docx.md` — bối cảnh Big Data, Parquet, công thức.
- `docs/giá trị cần tính.md` — công thức và dependency metric/ML.
- `docs/DDD.md` — thiết kế CSDL logic.
- `docs/ghi_chu_ky_thuat.md` — quyết định mở, watermark, idempotency, hai dự án.
- `ingestion/README.md`, `processing/README.md`, `ingestion/scripts/parser/README.md`.

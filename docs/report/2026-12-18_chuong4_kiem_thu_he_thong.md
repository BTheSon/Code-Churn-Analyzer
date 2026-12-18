# Báo cáo Thực thi Kiểm thử Hệ thống — Chương 4 (2026-12-18)

## 1. Môi trường thực thi

- **Hệ điều hành & phần cứng:** Windows 11, RAM 16 GB, ổ SSD (máy phát triển mục 3.3).
- **Hạ tầng Docker (`deploy/docker-compose.yml` profile `core`):**
  - `kafka`: `apache/kafka:3.8.0` (KRaft, cổng `9092`).
  - `clickhouse`: `clickhouse/clickhouse-server:24.3` (cổng `8123` HTTP, `9000` Native).
- **Xử lý & API:** Python 3.13 (`processing/.venv`, `ingestion/.venv`, `api/.venv`), Apache Spark 4.x local, FastAPI + `clickhouse-connect` (pool `LifoQueue` kết nối tới `127.0.0.1:8123`).
- **Dữ liệu thật trong ClickHouse `default`:** **3.439.942** bản ghi trên 9 repository (`2025-01-06` → `2026-11-16`):
  - `file_changes`: `71.739` (`sqlite_sqlite` + `postgres_postgres`)
  - `daily_activity`: `5.043`
  - `file_week_metrics`: `3.331.121` (9 repo)
  - `repo_week_entropy`: `882` (9 repo × 98 tuần)
  - `file_week_risk`: `31.157` (`sqlite_sqlite`: `4.753`, `postgres_postgres`: `26.404`)

## 2. Kết quả chi tiết theo Test Case (`TC-01`..`TC-14`)

| Mã | Yêu cầu | Kết quả thực tế | Đánh giá |
|---|---|---|---|
| `TC-01` | `FR-04` | `tests/processing/test_cleaning.py` → 4 passed; `ING-02` lọc binary, `0/0`, merge, lockfile/vendor/generated, bot, date bounds; whitespace-only và rename hoãn theo `DEC-29` (`GAP-19`) | Đạt một phần |
| `TC-02` | `FR-06`, `NFR-06` | Gửi 2.000 event (1.000 bản ghi × 2 lần) qua Kafka → `STR-01` → ClickHouse DB tạm: `file_changes` = `1.000`, `file_changes FINAL` = `1.000`, `uniqExact` = `1.000`, `daily_activity` `added = 5.000`, `deleted = 2.000` | Đạt |
| `TC-03` | `FR-07`, `NFR-05` | Repo Git 300 commit (gồm merge + rename) chạy `ING-01` → `churn-parser` → `ING-02` → `MET-01`: khớp **46/46** dòng tuần với script tính độc lập; **299/299** `loc_after` khớp `git show` | Đạt |
| `TC-04` | `FR-08`, `NFR-05` | `tests/processing/test_entropy.py` → 4 passed (`n=1 → 0.0`, `n` tệp đều `→ 1.0`, `n=0 → NULL`, tổng `entropy_contrib == entropy_raw`) | Đạt |
| `TC-05` | `FR-03`, `FR-10` | Tạo 3 commit mới ở tuần `2026-03-09`: `ING-01 --mode incremental` (`commits_selected=3`) → `ING-02` ghép delta → `MET-01` scoped cập nhật đúng tuần mới (`churn_abs=91`, `churn_count=3`), tuần cũ không đổi | Đạt |
| `TC-06` | `FR-09`, `NFR-07` | Đơn repo (`sqlite_sqlite`, `test=950`): `p@10 = 1,00` vs `0,70`, `p@20 = 0,95` vs `0,65`, Spearman `0,438` vs `0,084`. Đa repo 5 repo (`test=96.460`): `p@10 = 0,80` vs `0,00`, `p@20 = 0,65` vs `0,10`, Spearman `0,319` vs `0,085` | Đạt |
| `TC-07` | `FR-12` | `GET /risk-ranking`: 200 giảm dần (50 dòng), 422 sai tham số, `[]` repo rỗng; `tests/api` 8/8 passed | Đạt |
| `TC-08` | `FR-12`, `FR-15` | `GET /entropy` (98 dòng), `GET /health` (`status="ok"`, `total=3.439.942`), `GET /openapi.json` (7 endpoint chỉ `GET`) | Đạt |
| `TC-09` | `FR-13`, `FR-14` | Đổi repo (`sqlite_sqlite` ↔ `postgres_postgres`) & lọc khoảng tuần (98 → 11 tuần) qua API thật; UI đã pass 19 unit test + 4 kịch bản mock trước đó, chưa cài `node_modules` để chạy lại trình duyệt live | Đạt một phần |
| `TC-10` | `NFR-01` | 100 lần/endpoint trên 9 repo: 7/7 endpoint đạt `p95 < 100 ms` (`23,12 ms` – `85,22 ms`) | Đạt |
| `TC-11` | `NFR-02` | 10 vòng Kafka → Spark → ClickHouse: `[15.913, 12.381, 11.621, 12.489, 11.423, 10.762, 10.664, 10.137, 10.041, 8.401]` s → trung vị **11,093 s** | Đạt |
| `TC-12` | `NFR-04` | **4.536.284** bản ghi thật (`2025–2026`, 5 repo lớn) → **2.941.461** dòng tuần trong **12,6 s** (**360.022,5 dòng/s**), RSS `155,9 MB`, **0 OOM**; chưa chạy soak 2 giờ | Đạt một phần |
| `TC-13` | `FR-02`, `FR-05` | `ING-01` → `ING-02` → `KFK-01` phát 299 `file_change` + 298 `commit` events lên Kafka; consume khớp 100%, `schema_version=1` | Đạt |
| `TC-14` | `FR-01` | `load_config` với 2 repo có 1 repo thiếu `clone_url`: fail-fast `ConfigError` chỉ rõ `repositories[2]: thiếu trường clone_url` | Đạt |

## 3. Số liệu chi tiết Benchmark API (`TC-10`, 100 lần lặp/endpoint)

| Endpoint | Số dòng trả về | `p50` (ms) | `p95` (ms) | `min` (ms) | `max` (ms) | `mean` (ms) |
|---|---:|---:|---:|---:|---:|---:|
| `GET /risk-ranking` | 100 | 20,64 | 23,12 | 17,14 | 26,98 | 20,84 |
| `GET /churn-weekly` | 98 | 22,35 | 32,16 | 19,22 | 66,61 | 23,94 |
| `GET /entropy` | 98 | 23,47 | 37,41 | 18,56 | 56,09 | 25,00 |
| `GET /authors` | 8 | 26,50 | 39,98 | 20,30 | 51,27 | 27,53 |
| `GET /commits-weekly` | 98 | 35,82 | 55,76 | 30,50 | 93,81 | 38,54 |
| `GET /health` | 1 | 54,34 | 65,80 | 45,60 | 115,52 | 56,15 |
| `GET /repositories` | 10 | 69,21 | 85,22 | 61,82 | 105,01 | 71,49 |

## 4. Số liệu Mở rộng (`NFR-10`)

### Theo kích thước dữ liệu (`year=2026`, `local[4]`)

| Tập dữ liệu | Số bản ghi đầu vào | Dòng `file_week_metrics` | Tuần entropy | Thời gian (s) | Thông lượng (dòng/s) |
|---|---:|---:|---:|---:|---:|
| 1 repo (`sqlite_sqlite`) | 9.566 | 2.584 | 46 | 1,65 | 5.797,6 |
| 5 repo | 830.189 | 363.847 | 230 | 3,94 | 210.707,9 |
| 9 repo | 2.758.454 | 1.567.047 | 414 | 8,39 | 328.778,8 |

### Theo số lõi Spark (5 repo, `year=2026`, `363.847` dòng tuần)

| Cấu hình | Thời gian xử lý (s) | Speedup so với `local[1]` |
|---|---:|---:|
| `local[1]` | 11,74 | 1,00× |
| `local[2]` | 10,13 | 1,16× |
| `local[4]` | 9,49 | 1,24× |

## 5. Các lỗi tích hợp đã phát hiện và khắc phục trong quá trình kiểm thử

1. **Đọc nhầm `_metadata.json` (`ML-02` → `ML-03`):** sửa `processing/ml/risk_trainer_cli.py` thêm `.option("pathGlobFilter", "*.parquet")` và chuyển đường dẫn metadata mặc định trong `processing/ml/risk_dataset.py` ra ngoài thư mục Parquet.
2. **Độ trễ handshake `localhost` trên Windows (`TC-10`):** chuyển mặc định `CLICKHOUSE_HOST` sang `127.0.0.1` và dùng `queue.LifoQueue` pool trong `api/app/main.py`, giảm `p95` từ `219–342 ms` xuống `23–85 ms`.
3. **Thiếu cột partition Hive khi `KFK-01` đọc đầu ra `ING-02` (`TC-13`):** bổ sung suy diễn `repo` và `week_start` từ tên partition trong `ingestion/kafka_producer/feed.py` + regression test trong `tests/ingestion/test_kafka_producer.py`.

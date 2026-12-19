# Processing — Batch churn/entropy, benchmark và Spark Structured Streaming

`processing/` là tầng tính toán batch đặt sau `ingestion/`: đọc Parquet do parser tạo ra,
tính `loc_after`, làm sạch dữ liệu, tính churn và entropy theo tuần, xuất báo cáo, kiểm chứng
và chạy benchmark skew.

Mã nguồn hiện có **entry point batch** (`loc`/`cleaning`/`metrics`/`report`), **job tính metrics theo scope** (`processing.metrics_job`), **pipeline MLlib** (`processing.ml`: `ML-01..ML-04`) và **job Structured Streaming** (`STR-01`: Kafka `commits.raw` → ClickHouse `file_changes`). Tính metrics/ML chạy ở chế độ batch/scoped; tài liệu này mô tả đúng những gì mã nguồn đang làm.

---

## 1. Phạm vi và luồng dữ liệu

### 1.1. Mục tiêu

- **Một nguồn dữ liệu duy nhất**: mọi metric đều đọc từ Parquet đã làm sạch, không đọc lại Git.
- **Tái lập được**: cùng input và cùng tham số cho ra cùng kết quả metric (riêng `updated_at`
  là timestamp của lần chạy).
- **An toàn khi lỗi**: `loc` ghi qua thư mục tạm rồi đổi tên; full build metrics ghi vào
  `_staging` rồi mới thay thế thư mục đích.
- **Chạy được trên máy cá nhân**: xử lý tuần tự từng repo, mặc định driver 4 GB, 8 shuffle
  partition, nén ZSTD.

### 1.2. Luồng tổng quát

```text
data/parquet/                                  # output của ingestion/scripts/parser
└── repo=<repo_id>/year=YYYY/week_start=YYYY-MM-DD/
    ├── commits/*.parquet
    └── file_changes/*.parquet
            │
            ├── processing.loc ──────────────► data/loc/repo=<repo_id>/
            │                                        │
            └── processing.cleaning ◄────────────────┘
                        │
                        ▼
                data/cleaned/
                ├── file_changes/repo=.../year=.../week_start=.../
                └── commits/repo=.../year=.../week_start=.../
                        │
                        ▼
                processing.build_metrics
                        │
                        ├──► data/metrics/file_week/
                        ├──► data/metrics/repo_week_entropy/
                        └──► data/metrics/_meta/run.json
                                    │
                                    ├── processing.report_data ──► data/reports/
                                    └── processing.verify_metrics ─► data/metrics/_meta/verify_<repo>.json
```

Nhánh streaming (STR-01) chạy song song với batch:

```text
Kafka commits.raw
      │  Spark Structured Streaming (processing.streaming)
      ├── validate envelope/payload
      ├── record lỗi ──► data/streaming_quarantine/batch_id=<id>/
      └── file_change ──► ClickHouse file_changes (storage.clickhouse.sink, append_new)
```

Hai nhánh kiểm tra/đo lường chạy độc lập, không sửa dữ liệu chính thức:

```text
processing.verify_loc   ──► đối chiếu parquet + loc + cleaned, tùy chọn so với Git
processing.benchmark_skew   ──► data/metrics/_benchmark/
processing.benchmark_layout ──► data/metrics/_benchmark_layout/ + JSON trong data/reports/
```

### 1.3. Thứ tự chạy

| Bước | Entry point | Đọc | Ghi |
|---|---|---|---|
| 1 | `processing.loc` | `data/parquet` | `data/loc` |
| 2 | `processing.cleaning` | `data/parquet` + `data/loc` | `data/cleaned` |
| 3 | `processing.build_metrics` | `data/cleaned/file_changes` | `data/metrics` |
| 4 | `processing.report_data` | `data/metrics` | `data/reports` |
| 5 | `processing.verify_loc` (tùy chọn) | `data/parquet`, `data/loc`, `data/cleaned` | `data/loc/_meta` |
| 6 | `processing.verify_metrics` (tùy chọn) | `data/cleaned`, `data/metrics` | `data/metrics/_meta` |
| 7 | `processing.benchmark_skew` (tùy chọn) | `data/cleaned/file_changes` | `data/metrics/_benchmark` |
| 8 | `processing.benchmark_layout` (tùy chọn) | `data/cleaned/file_changes` | `data/metrics/_benchmark_layout` + JSON |
| 9 | `processing.streaming` (song song) | Kafka `commits.raw` | ClickHouse `file_changes` + quarantine |

Bước 1–4 là pipeline chính. Bước 5–8 chỉ phục vụ kiểm chứng và báo cáo, có thể bỏ qua khi
chỉ cần metric.

---

## 2. Cấu trúc thư mục

```text
processing/
├── README.md                  # tài liệu này
├── __init__.py                # đánh dấu package Python
├── requirements.txt           # dependency Python
├── spark.py                   # [thư viện] factory SparkSession dùng chung
├── path_rules.py              # [thư viện] chuẩn hóa path + lọc binary/vendor/lockfile
├── metrics.py                 # [thư viện] đọc, validate, build file_week
├── entropy.py                 # [thư viện] tính entropy từ file_week
├── loc.py                     # [CLI] tính loc_after theo first-parent
├── cleaning.py                # [CLI] làm sạch parquet -> cleaned
├── build_metrics.py           # [CLI] build file_week + repo_week_entropy
├── report_data.py             # [CLI] xuất CSV/JSON báo cáo
├── verify_loc.py              # [CLI] kiểm chứng chuỗi LOC
├── verify_metrics.py          # [CLI] kiểm chứng metrics bằng pandas/pyarrow
├── benchmark_skew.py          # [CLI] benchmark baseline/optimized/salted
├── benchmark_layout.py        # [CLI] so sánh bố cục ghi Parquet
└── streaming/                 # [CLI] STR-01: Kafka -> ClickHouse file_changes
    ├── config.py              # cấu hình Kafka/checkpoint/quarantine/trigger
    ├── parse.py               # parse envelope -> file_changes/commits/invalid
    ├── quarantine.py          # ghi record lỗi theo batch
    ├── batch.py               # foreachBatch: validate -> sink
    ├── job.py                 # dựng Kafka source + streaming query
    └── cli.py                 # python -m processing.streaming
```

Quy ước: `[CLI]` có hàm `main()` và khối `if __name__ == "__main__"`; `[thư viện]` chỉ cung
cấp hàm/constant để file khác import, không chạy trực tiếp.

---

## 3. Môi trường và cài đặt

### 3.1. Yêu cầu

| Thành phần | Yêu cầu | Đã kiểm chứng |
|---|---|---|
| Python | 3.10+ | 3.13 |
| Java | 17+ (Spark 4.x) | Java 22 |
| Apache Spark | 4.x | 4.2.0 |
| RAM | 16 GB khuyến nghị | 16 GB |
| Hệ điều hành | Windows, Linux, macOS | Windows |

Spark chạy ở chế độ `local[*]`. Batch không cần cluster, Kafka hay ClickHouse; riêng
`processing.streaming` cần Kafka + ClickHouse và connector Kafka (tự tải qua Maven).

### 3.2. Tạo môi trường ảo

Chạy từ **thư mục gốc dự án**:

```powershell
python -m venv .\processing\.venv
.\processing\.venv\Scripts\python.exe -m pip install --upgrade pip
.\processing\.venv\Scripts\python.exe -m pip install -r .\processing\requirements.txt
```

Trên Linux/macOS, thay đường dẫn bằng `processing/.venv/bin/python`.

`requirements.txt` hiện có:

```text
pyspark>=4.0.0
pyyaml>=6.0
pytest>=8.0.0
```

**Lưu ý quan trọng:** `report_data.py` dùng trực tiếp `pandas` và `verify_metrics.py` dùng
trực tiếp `pandas` + `pyarrow`, nhưng hai gói này không được khai báo trong
`requirements.txt` (PySpark 4.2 chỉ kéo theo `py4j`). Nếu môi trường chưa có, cài thêm:

```powershell
.\processing\.venv\Scripts\python.exe -m pip install pandas pyarrow
```

Kiểm tra nhanh:

```powershell
.\processing\.venv\Scripts\python.exe -c "import pyspark, pandas, pyarrow, yaml; print('ok')"
```

### 3.3. Cách gọi module

Mọi lệnh dưới đây chạy từ thư mục gốc dự án và dùng dạng `-m processing.<module>`. Không
chạy `python processing/loc.py` trực tiếp, vì import nội bộ `from processing...` sẽ không
tìm thấy package.

Đặt biến cho gọn:

```powershell
$py = ".\processing\.venv\Scripts\python.exe"
& $py -m processing.loc --help
```

---

## 4. Hợp đồng dữ liệu

### 4.1. Input từ parser

`data/parquet/repo=<repo_id>/year=YYYY/week_start=YYYY-MM-DD/` chứa hai dataset:

| Dataset | Cột tối thiểu cần cho processing |
|---|---|
| `commits` | `commit_hash`, `parent_hashes`, `author_date`, `author_email`, `author_name` |
| `file_changes` | `commit_hash`, `file_path`, `author_date`, `author_email`, `author_name`, `added_lines`, `deleted_lines` |

`loc_after` trong Parquet thô là NULL; giá trị thật được tính ở bước `loc`.

### 4.2. `data/loc`

Mỗi repo có một thư mục phẳng:

```text
data/loc/
├── repo=<repo_id>/
│   ├── part-*.parquet
│   └── _SUCCESS
└── _meta/
    ├── repo=<repo_id>.json
    └── run.json
```

Schema:

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `repo` | string | ID repo |
| `commit_hash` | string | Commit chứa thay đổi |
| `file_path` | string | Đường dẫn đã chuẩn hóa |
| `loc_after` | long | Số dòng của file sau commit; có thể âm nếu dữ liệu không nhất quán |
| `loc_confident` | boolean | `false` khi commit thuộc một root bị thiếu first-parent (lịch sử không đầy đủ) |

### 4.3. `data/cleaned`

```text
data/cleaned/
├── file_changes/repo=<repo_id>/year=YYYY/week_start=YYYY-MM-DD/*.parquet
└── commits/repo=<repo_id>/year=YYYY/week_start=YYYY-MM-DD/*.parquet
```

`file_changes` sạch có các cột nghiệp vụ của parser, thêm `loc_after` đã join; `repo`,
`year`, `week_start` là partition column. `commits` chỉ giữ commit còn ít nhất một
file_change hợp lệ.

### 4.4. `data/metrics`

```text
data/metrics/
├── file_week/repo=<repo_id>/week_start=YYYY-MM-DD/*.parquet
├── repo_week_entropy/repo=<repo_id>/*.parquet
├── _meta/
│   ├── run.json
│   ├── repos/repo=<repo_id>.json
│   └── verify_<repo_id>.json          # do verify_metrics tạo
├── _staging/<run_id>/                 # tạm, bị xóa sau full run
├── _benchmark/                        # do benchmark_skew tạo
└── _benchmark_layout/                 # do benchmark_layout tạo
```

#### Bảng `file_week`

Mỗi hàng là một cặp `(repo, week_start, file_path)`.

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `repo` | string | ID repo (partition) |
| `week_start` | date | Thứ Hai đầu tuần ISO (partition) |
| `file_path` | string | Đường dẫn chuẩn hóa |
| `churn_abs` | long | Tổng `added_lines + deleted_lines` trong tuần |
| `churn_rel` | double / NULL | `churn_abs / loc_after_week_end` khi hợp lệ và mẫu > 0 |
| `churn_count` | long | Số commit đóng góp vào file trong tuần |
| `n_authors` | long | Số author_email khác nhau |
| `loc_after_week_end` | long / NULL | LOC sau commit cuối tuần theo `(author_date, commit_hash)` |
| `loc_valid` | boolean | `loc_after_week_end IS NOT NULL AND >= 0` |
| `last_commit_hash` | string | Commit cuối tuần của file |
| `entropy_contrib` | double / NULL | `-p_i * log2(p_i)`; NULL nếu churn hoặc tổng churn không dương |
| `updated_at` | timestamp | Thời điểm tính |

#### Bảng `repo_week_entropy`

Mỗi hàng là một cặp `(repo, week_start)`.

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `repo` | string | ID repo (partition) |
| `week_start` | date | Thứ Hai đầu tuần |
| `n_files` | long | Số file có `churn_abs > 0` |
| `total_churn` | long | Tổng churn dương trong tuần |
| `entropy_raw` | double / NULL | `-sum(p_i * log2(p_i))`; NULL khi `n_files = 0` |
| `entropy_norm` | double / NULL | Entropy chuẩn hóa trong `[0, 1]` |
| `updated_at` | timestamp | Thời điểm tính |

### 4.5. Bất biến và công thức

- Khử trùng lặp theo khóa logic `(repo, commit_hash, file_path)` trước khi cộng churn.
- `week_start` là thứ Hai theo lịch ISO, tính theo UTC.
- `loc_after_week_end` lấy theo thứ tự sự kiện Git `(author_date, commit_hash)`, không theo
  thứ tự file hay thứ tự Kafka.
- Công thức:

```text
C_abs   = sum(added_lines + deleted_lines)
C_rel   = C_abs / loc_after_week_end   nếu loc_valid và loc_after_week_end > 0
        = NULL                          ngược lại

p_i     = C_abs_i / total_churn        chỉ xét file có C_abs > 0
H_raw   = -sum(p_i * log2(p_i))
H_norm  = NULL                         nếu n_files = 0
        = 0                            nếu n_files = 1
        = H_raw / log2(n_files)        nếu n_files > 1
```

- **Không thay NULL bằng 0** đối với `churn_rel`, `entropy_raw`, `entropy_norm`.
- Không lọc bỏ `churn_abs = 0` khỏi `file_week`; entropy dùng thông tin này để biết tuần có
  tồn tại nhưng không có churn dương (`n_files = 0`).
- `entropy_contrib` là thành phần cộng dồn, **không phải** `entropy_norm`.

---

## 5. Phân loại file: CLI và thư viện

### 5.1. Entry point trực tiếp

Tám file có `main()` và chạy được bằng `python -m`:

| File | Vai trò | Input chính | Output chính |
|---|---|---|---|
| `loc.py` | Tính `loc_after` | `data/parquet` | `data/loc` |
| `cleaning.py` | Làm sạch dữ liệu | `data/parquet`, `data/loc` | `data/cleaned` |
| `build_metrics.py` | Tính churn + entropy | `data/cleaned/file_changes` | `data/metrics` |
| `report_data.py` | Xuất báo cáo | `data/metrics` | `data/reports` |
| `verify_loc.py` | Kiểm chứng LOC | `data/parquet`, `data/loc`, `data/cleaned` | `data/loc/_meta` |
| `verify_metrics.py` | Kiểm chứng metrics | `data/cleaned`, `data/metrics` | `data/metrics/_meta` |
| `benchmark_skew.py` | Benchmark skew/hiệu năng | `data/cleaned/file_changes` | `data/metrics/_benchmark` |
| `benchmark_layout.py` | So sánh layout ghi | `data/cleaned/file_changes` | JSON + `_benchmark_layout` |

### 5.2. Thư viện không có entry point

Năm file chỉ được import, không có `__main__`:

| File | Nội dung chính | Được dùng bởi |
|---|---|---|
| `__init__.py` | Docstring package | Python import |
| `spark.py` | `create_spark_session`, `configure_console_encoding` | Tất cả CLI |
| `path_rules.py` | Chuẩn hóa path, lọc path bị ignore | `cleaning`, `loc` |
| `metrics.py` | Đọc/validate `file_changes`, build `file_week` | `build_metrics`, `entropy`, `benchmark_skew` |
| `entropy.py` | Tính/validate entropy, gắn `entropy_contrib` | `build_metrics`, `benchmark_skew` |

`requirements.txt` là file cấu hình dependency, không phải module Python.

### 5.3. Quan hệ import

| File | Import nội bộ | Được dùng bởi |
|---|---|---|
| `spark.py` | — | tất cả |
| `path_rules.py` | — | `cleaning.py`, `loc.py` |
| `metrics.py` | — | `entropy.py`, `build_metrics.py`, `benchmark_skew.py` |
| `entropy.py` | `metrics.py` | `build_metrics.py`, `benchmark_skew.py` |
| `cleaning.py` | `path_rules.py`, `spark.py` | `loc.py` (chỉ lấy `DEFAULT_INPUT_ROOT`) |
| `loc.py` | `cleaning.py`, `path_rules.py`, `spark.py` | — |
| `build_metrics.py` | `entropy.py`, `metrics.py`, `spark.py` | `benchmark_skew.py` |
| `benchmark_skew.py` | `build_metrics.py`, `entropy.py`, `metrics.py`, `spark.py` | `benchmark_layout.py` |
| `benchmark_layout.py` | `benchmark_skew.py`, `spark.py` | — |
| `report_data.py` | `spark.py` | — |
| `verify_loc.py` | `ingestion.config.repo_id_for`, `spark.py` | — |
| `verify_metrics.py` | `spark.py` (chỉ `PROJECT_ROOT`) | test tích hợp |

Hai điểm coupling cần biết khi refactor:

1. `loc.py` import `DEFAULT_INPUT_ROOT` từ `cleaning.py` để dùng chung đường dẫn mặc định
   `data/parquet`. Đổi một trong hai cần đổi cả hai.
2. `verify_loc.py` import `repo_id_for` từ `ingestion/config.py` để ánh xạ repo trong
   `config/repos.yaml` sang `repo_id`. Đây là phụ thuộc duy nhất của `processing` vào
   `ingestion`.

Ngoài ra, các hàm public của `metrics`, `entropy`, `cleaning`, `loc`, `build_metrics`,
`report_data` và `benchmark_skew` được import trong `tests/processing`; test không nằm trong
luồng chạy production.

Như vậy, các file **không được module production nào import** là `loc.py`, `report_data.py`,
`verify_loc.py`, `verify_metrics.py` và `benchmark_layout.py`. Chúng là entry point cuối hoặc
công cụ đo độc lập, không tham gia chuỗi import của pipeline.

---

## 6. Chi tiết từng file

### 6.1. `loc.py` — tính `loc_after`

**Vai trò.** Parser không biết số dòng còn lại của file sau mỗi commit. `loc.py` dựng lại
chuỗi first-parent của từng file: mỗi commit tạo một sự kiện bắt đầu (cộng `added - deleted`)
và một sự kiện kết thúc (trừ `added - deleted`), rồi cộng dồn theo vị trí trong cây để ra
`loc_after` tại từng commit.

**Cách chạy:**

```powershell
& $py -m processing.loc --repo sqlite_sqlite --driver-memory 6g --cores 8
```

Chạy tất cả repo:

```powershell
& $py -m processing.loc
```

**Tham số:**

| Tham số | Mặc định | Ý nghĩa |
|---|---|---|
| `--parquet-root` | `data/parquet` | Thư mục chứa `repo=*/year=*/week_start=*/{commits,file_changes}` |
| `--loc-root` | `data/loc` | Thư mục ghi kết quả |
| `--repo` | rỗng (tất cả) | Chọn repo; lặp lại được; nhận `name` hoặc `repo=name` |
| `--driver-memory` | `4g` | Bộ nhớ driver Spark |
| `--cores` | `0` | `0` = `local[*]`; `n > 0` = `local[n]` |
| `--shuffle-partitions` | `16` | Số partition khi tạo DataFrame rừng commit |
| `--broadcast-forest` | `auto` | `auto`: broadcast nếu ≤ 500.000 commit; hoặc `true`/`false` |
| `--force` | tắt | Ghi đè `repo=<id>` đã có `_SUCCESS` |
| `--min-free-gb` | `8.0` | Dừng nếu ổ đĩa còn ít hơn ngưỡng này |

**Input:**

- `data/parquet/repo=<id>/year=*/week_start=*/commits/*.parquet`
- `data/parquet/repo=<id>/year=*/week_start=*/file_changes/*.parquet`

**Output:**

- `data/loc/repo=<id>/*.parquet` (schema ở mục 4.2), kèm `_SUCCESS`.
- `data/loc/_meta/repo=<id>.json`: số commit, root, dangling root, số hàng, LOC âm, min/max,
  thời gian chạy.
- `data/loc/_meta/run.json`: tổng hợp các repo đã chạy.

**Hành vi cần biết:**

- Nếu `data/loc/repo=<id>/_SUCCESS` đã tồn tại và không có `--force`, repo đó được bỏ qua.
- Ghi vào `data/loc/_partial/repo=<id>` rồi đổi tên thành thư mục đích; không để lại thư mục
  dở dang.
- `loc_after < 0` không bị xóa; chỉ in cảnh báo và ghi vào metadata. Đây là dấu hiệu dữ liệu
  first-parent không nhất quán.
- `loc_confident = false` khi commit thuộc root bị thiếu first-parent; không chặn pipeline.

**Prerequisite:** đã chạy parser và có đủ `commits` + `file_changes`.

---

### 6.2. `cleaning.py` — làm sạch dữ liệu

**Vai trò.** Đọc Parquet thô, chuẩn hóa path/email/tên, loại binary, file sinh tự động,
lockfile, bot, ngày bất thường, thay đổi 0 dòng và commit merge; sau đó join `loc_after` đã
tính trước. Kết quả là hai bảng sạch `file_changes` và `commits`.

**Cách chạy:**

```powershell
& $py -m processing.cleaning --repo sqlite_sqlite
```

Chạy tất cả repo:

```powershell
& $py -m processing.cleaning --driver-memory 6g
```

Chạy khi chưa có `data/loc` (chấp nhận `loc_after` NULL):

```powershell
& $py -m processing.cleaning --no-loc
```

**Tham số:**

| Tham số | Mặc định | Ý nghĩa |
|---|---|---|
| `--input-root` | `data/parquet` | Nguồn Parquet thô |
| `--output-root` | `data/cleaned` | Đích ghi hai dataset sạch |
| `--loc-root` | `data/loc` | Nguồn `loc_after` |
| `--rules` | `config/cleaning_rules.yaml` | Quy tắc lọc |
| `--repo` | rỗng (tất cả) | Chọn repo; lặp lại được |
| `--driver-memory` | `4g` | Bộ nhớ driver |
| `--cores` | `0` | `0` = `local[*]` |
| `--shuffle-partitions` | `8` | Số shuffle partition |
| `--no-loc` | tắt | Không bắt buộc `data/loc`; `loc_after` sẽ NULL |

**Input:**

- `data/parquet/repo=<id>/.../commits/*.parquet`
- `data/parquet/repo=<id>/.../file_changes/*.parquet`
- `data/loc/repo=<id>/*.parquet` (trừ khi `--no-loc`)

**Output:**

- `data/cleaned/file_changes/repo=<id>/year=<YYYY>/week_start=<YYYY-MM-DD>/*.parquet`
- `data/cleaned/commits/repo=<id>/year=<YYYY>/week_start=<YYYY-MM-DD>/*.parquet`

Ghi theo chế độ dynamic partition overwrite: mỗi repo chỉ thay thế các partition của chính nó,
không xóa dữ liệu repo khác.

**Quy tắc lọc** nằm trong `config/cleaning_rules.yaml`:

| Nhóm | Nội dung |
|---|---|
| `date_bounds` | `min_date: 1990-01-01`, loại ngày tương lai |
| `ignored_directories` | `node_modules`, `vendor`, `build`, `dist`, `.venv`, … |
| `ignored_filenames` | lockfile như `package-lock.json`, `yarn.lock`, `cargo.lock`, … |
| `ignored_suffixes` | file sinh tự động như `.min.js`, `.map`, `_pb2.py` |
| `binary_extensions` | `.png`, `.zip`, `.exe`, `.so`, … |
| `bot_substrings` | `[bot]`, `dependabot`, `renovate`, `github-actions`, … |

**Prerequisite:** đã chạy `processing.loc` (trừ khi dùng `--no-loc`). Nếu thiếu thư mục loc,
chương trình dừng với `FileNotFoundError`.

---

### 6.3. `build_metrics.py` — build metrics

**Vai trò.** Đọc `data/cleaned/file_changes`, khử trùng lặp, tính `file_week`, tính entropy
theo tuần, gắn `entropy_contrib`, rồi ghi Parquet partition và metadata.

**Cách chạy full build:**

```powershell
& $py -m processing.build_metrics --driver-memory 6g
```

**Cách chạy theo repo và khoảng tuần:**

```powershell
& $py -m processing.build_metrics --repo sqlite_sqlite --start-week 2025-01-06 --end-week 2026-11-16
```

`--start-week` và `--end-week` phải là **thứ Hai**. Ngày bắt đầu/kết thúc đều bao gồm hai đầu.

**Tham số:**

| Tham số | Mặc định | Ý nghĩa |
|---|---|---|
| `--cleaned-root` | `data/cleaned/file_changes` | Nguồn `file_changes` sạch |
| `--output-root` | `data/metrics` | Đích ghi metrics |
| `--repo` | rỗng (tất cả) | Chọn repo; lặp lại được |
| `--start-week` | `None` | Tuần bắt đầu, dạng `YYYY-MM-DD`, phải là thứ Hai |
| `--end-week` | `None` | Tuần kết thúc, dạng `YYYY-MM-DD`, phải là thứ Hai |
| `--salt-buckets` | `0` | `> 0` bật tổng hợp hai pha có salt; mặc định tắt |
| `--strict` | tắt | Dừng ngay nếu dữ liệu vi phạm quy ước |
| `--driver-memory` | `4g` | Bộ nhớ driver |
| `--cores` | `0` | `0` = `local[*]` |
| `--shuffle-partitions` | `8` | Số shuffle partition |
| `--min-free-gb` | `5.0` | Dừng nếu ổ đĩa còn ít hơn ngưỡng |

**Input:** `data/cleaned/file_changes/repo=<id>/year=*/week_start=*/*.parquet`.

**Output:**

- `data/metrics/file_week/` — partition theo `(repo, week_start)`, nén ZSTD.
- `data/metrics/repo_week_entropy/` — partition theo `repo`.
- `data/metrics/_meta/run.json` — mode, scope, config, thống kê từng repo, totals.
- `data/metrics/_meta/repos/repo=<id>.json` — metadata từng repo.

**Full run và scoped run:**

| Chế độ | Điều kiện | Cách ghi |
|---|---|---|
| Full | Không truyền cả `--start-week` lẫn `--end-week` | Ghi vào `_staging/<run_id>`, sau khi mọi repo thành công mới thay thế toàn bộ `file_week` và `repo_week_entropy` |
| Scoped | Truyền ít nhất một trong hai | Ghi đè động đúng các partition `(repo, week_start)` của `file_week`; entropy được tính lại **toàn bộ lịch sử repo** rồi thay thế `repo=<id>` |

Entropy luôn được tính trên toàn bộ lịch sử của repo, kể cả khi chỉ ghi một khoảng tuần, để
việc thay thế partition `repo=<id>` không ghép sai dữ liệu cũ và mới.

**Prerequisite:** đã chạy `processing.cleaning`.

---

### 6.4. `report_data.py` — xuất báo cáo

**Vai trò.** Đọc `file_week`, `repo_week_entropy` và metadata/benchmark để sinh các bảng CSV
và JSON phục vụ báo cáo. Không sửa metrics.

**Cách chạy:**

```powershell
& $py -m processing.report_data
```

**Tham số:**

| Tham số | Mặc định | Ý nghĩa |
|---|---|---|
| `--metrics-root` | `data/metrics` | Nguồn metrics |
| `--reports-root` | `data/reports` | Đích ghi báo cáo |
| `--driver-memory` | `4g` | Bộ nhớ driver |
| `--cores` | `0` | `0` = `local[*]` |
| `--shuffle-partitions` | `8` | Số shuffle partition |

**Input:**

- `data/metrics/file_week`
- `data/metrics/repo_week_entropy`
- `data/metrics/_meta/run.json` (cho `repo_summary`/`metrics_summary`)
- `data/metrics/_meta/benchmark.json` hoặc `data/metrics/_benchmark/_meta/benchmark.json`
  (tùy chọn)

**Output trong `data/reports`:**

| File | Nội dung |
|---|---|
| `entropy_series.csv` | Chuỗi entropy theo từng `(repo, week_start)` |
| `entropy_yearly.csv` | Trung bình/min/max entropy theo `(repo, year)` |
| `entropy_summary.csv` | Tổng hợp entropy theo repo + dòng `ALL` |
| `churn_rel_summary.csv` | Thống kê `churn_rel` theo repo + `ALL` |
| `churn_rel_distribution.csv` | Phân phối `churn_rel` theo bucket, kèm `count` và `pct` |
| `repo_summary.csv` | Bảng tổng hợp một dòng/repo từ `run.json` |
| `metrics_summary.json` | Bản sao metadata của lần build metrics |
| `performance_before_after.csv` | Hiệu năng các variant benchmark (nếu có benchmark) |
| `skew_before_after.csv` | Thống kê skew task/records/bytes (nếu có benchmark) |
| `write_layout_before_after.csv` | Layout ghi của các variant có `write` (nếu có) |
| `benchmark_summary.json` | Tóm tắt benchmark: môi trường, dataset, gate, kết luận |

Nếu chưa có benchmark, các file benchmark được bỏ qua và chỉ in thông báo; đây không phải lỗi.
`write_layout_scoped.json` do `benchmark_layout.py` tạo **không** được `report_data` đọc tự
động; đó là artifact riêng để đưa vào báo cáo.

**Prerequisite:** đã build metrics; nếu chưa có `run.json` thì phần `repo_summary` bị bỏ qua.

---

### 6.5. `verify_loc.py` — kiểm chứng chuỗi LOC

**Vai trò.** Kiểm tra tính nhất quán của `commits`, `file_changes`, `loc` và `cleaned`:
số hàng, khóa trùng, merge commit, first-parent bị treo, LOC âm/NULL, và tùy chọn so sánh mẫu
`loc_after` với `git diff --numstat` (từ empty tree đến commit) trên repo local.

**Cách chạy:**

```powershell
& $py -m processing.verify_loc --repo sqlite_sqlite
```

Kiểm tra thêm 100 mẫu bằng Git:

```powershell
& $py -m processing.verify_loc --repo sqlite_sqlite --git-sample 100
```

**Tham số:**

| Tham số | Mặc định | Ý nghĩa |
|---|---|---|
| `--parquet-root` | `data/parquet` | Nguồn Parquet thô |
| `--loc-root` | `data/loc` | Nguồn LOC |
| `--cleaned-root` | `data/cleaned` | Nguồn cleaned để đối chiếu join |
| `--repo` | rỗng (tất cả) | Chọn repo; lặp lại được |
| `--git-sample` | `0` | Số mẫu đối chiếu với Git; `0` = bỏ qua |
| `--seed` | `42` | Seed chọn mẫu |
| `--driver-memory` | `4g` | Bộ nhớ driver |
| `--shuffle-partitions` | `8` | Số shuffle partition |

**Output:** `data/loc/_meta/verify=<repo_id>.json`, gồm:

- `commits`, `file_changes`, `loc_rows`, `loc_negative`, `loc_null`, `loc_unconfident`.
- `duplicate_commit_keys`, `duplicate_file_change_keys`, `dangling_first_parents`.
- `cleaned.loc_missing` / `cleaned.loc_null`: cleaned có khóa không tìm thấy trong loc.
- `git_sample`: số mẫu, số kiểm tra, số bỏ qua, số mismatch, tối đa 20 mẫu lỗi.

**Prerequisite:** đã có `data/parquet` và `data/loc`. Với `--git-sample > 0`, cần
`config/repos.yaml` và repo local tương ứng; file này dùng `repo_id_for` từ
`ingestion/config.py` để ánh xạ tên repo.

---

### 6.6. `verify_metrics.py` — kiểm chứng metrics độc lập

**Vai trò.** Tính lại `file_week` và entropy bằng **pandas/pyarrow** (không dùng Spark), rồi
so sánh với kết quả Spark của một repo. Đây là kiểm chứng độc lập, không dùng lại code
`metrics.py`/`entropy.py`.

**Cách chạy:**

```powershell
& $py -m processing.verify_metrics --repo sqlite_sqlite
```

**Tham số:**

| Tham số | Mặc định | Ý nghĩa |
|---|---|---|
| `--repo` | `sqlite_sqlite` | Repo cần kiểm chứng |
| `--cleaned-root` | `data/cleaned/file_changes` | Nguồn cleaned |
| `--metrics-root` | `data/metrics` | Nguồn metrics |
| `--output` | `None` | Ghi JSON; mặc định `data/metrics/_meta/verify_<repo>.json` |

**Output:** JSON gồm số hàng Python/Spark, số dòng thiếu mỗi phía, tổng mismatch, chi tiết
từng cột và `passed`. Chương trình trả **exit code 1** nếu có mismatch.

**So sánh:**

- `file_week`: khóa `(week_start, file_path)`; dung sai `1e-9` cho `churn_rel` và
  `entropy_contrib`; so khớp chính xác `loc_valid` và `last_commit_hash`.
- `repo_week_entropy`: khóa `week_start`; dung sai `1e-9` cho `entropy_raw` và
  `entropy_norm`.

**Prerequisite:** đã build metrics; cần `pandas` và `pyarrow`.

---

### 6.7. `benchmark_skew.py` — benchmark skew và hiệu năng

**Vai trò.** Chạy cùng một pipeline churn/entropy dưới nhiều cấu hình, đọc Spark event log để
đo thời gian task, số record/byte input, shuffle, spill, GC; từ đó đánh giá có cần salting hay
không.

**Cách chạy cơ bản:**

```powershell
& $py -m processing.benchmark_skew --repeats 3 --measure-write
```

Chạy trên một repo và khoảng tuần:

```powershell
& $py -m processing.benchmark_skew --repo sqlite_sqlite --start-week 2026-01-05 --end-week 2026-11-16 --repeats 3
```

**Tham số:**

| Tham số | Mặc định | Ý nghĩa |
|---|---|---|
| `--cleaned-root` | `data/cleaned/file_changes` | Nguồn cleaned |
| `--benchmark-root` | `data/metrics/_benchmark` | Thư mục chứa event log/output/metadata |
| `--repo` | rỗng (tất cả) | Chọn repo; lặp lại được |
| `--start-week` | `None` | Tuần bắt đầu, phải là thứ Hai |
| `--end-week` | `None` | Tuần kết thúc, phải là thứ Hai |
| `--repeats` | `3` | Số lần lặp cho `baseline` và `optimized` |
| `--driver-memory` | `4g` | Bộ nhớ driver |
| `--cores` | `0` | `0` = `local[*]` |
| `--measure-write` | tắt | Thêm `baseline_write` + `optimized_write` (mỗi variant 1 lần) |
| `--run-salted` | tắt | Chạy `salted` nếu cổng quyết định đạt |
| `--keep-output` | tắt | Giữ Parquet đầu ra; mặc định xóa sau khi đo |

**Các variant:**

| Variant | AQE | Shuffle partitions | Repartition theo khóa | Ghi Parquet | Salt |
|---|---|---|---|---|---|
| `baseline` | tắt | 200 | không | không | 0 |
| `optimized` | bật | 8 | có | không | 0 |
| `baseline_write` | tắt | 200 | không | có | 0 |
| `optimized_write` | bật | 8 | có | có | 0 |
| `salted` | bật | 8 | có | không | 4 |

**Output:**

- `data/metrics/_benchmark/_meta/benchmark.json` — metadata, dataset, config, runs, gate,
  kết luận.
- `data/metrics/_benchmark/events/<variant>_<run>/` — Spark event log.
- `data/metrics/_benchmark/output/<variant>_<run>/` — Parquet của variant có ghi; bị xóa
  cuối chương trình nếu không có `--keep-output`.

**Cổng salting:** chỉ chạy `salted` khi stage chậm nhất của `optimized` thỏa **cả ba**:

```text
duration_max_median_nonzero > 3
records_max_median_nonzero  > 10
spill_bytes                 > 0
```

Nếu không đạt, giữ `salt_buckets = 0`. Đây là quyết định có bằng chứng định lượng, không bật
salting mặc định.

**Prerequisite:** đã có `data/cleaned/file_changes`. Nếu muốn `report_data` tự đọc benchmark,
dùng `--benchmark-root data/metrics` hoặc để mặc định `_benchmark` (report_data có fallback).

---

### 6.8. `benchmark_layout.py` — so sánh bố cục ghi

**Vai trò.** Chạy hai variant ghi `baseline_write` và `optimized_write` trên cùng repo/khoảng
tuần, rồi xuất thống kê số file, dung lượng, số partition, số hàng và kích thước file. Dùng để
chứng minh tối ưu layout mà không đụng dữ liệu metrics chính thức.

**Cách chạy:**

```powershell
& $py -m processing.benchmark_layout --repo sqlite_sqlite
```

**Tham số:**

| Tham số | Mặc định | Ý nghĩa |
|---|---|---|
| `--repo` | `sqlite_sqlite` | Repo cần đo; lặp lại được |
| `--start-week` | `2026-01-05` | Tuần bắt đầu (nên là thứ Hai) |
| `--end-week` | `2026-11-16` | Tuần kết thúc (nên là thứ Hai) |
| `--driver-memory` | `6g` | Bộ nhớ driver |
| `--cores` | `0` | `0` = `local[*]` |
| `--cleaned-root` | `data/cleaned/file_changes` | Nguồn cleaned |
| `--benchmark-root` | `data/metrics/_benchmark_layout` | Nơi ghi event log/output tạm |
| `--output` | `data/reports/write_layout_scoped.json` | File JSON tổng hợp |

**Output:**

- `data/reports/write_layout_scoped.json`: mỗi variant gồm `wall_seconds`, `tasks`,
  `files`, `bytes`, `rows`, `partitions`, `rows_per_partition`, `file_size_bytes`.
- `data/metrics/_benchmark_layout/events/` và `output/`: dữ liệu đo; script **không tự xóa**
  output, có thể xóa thủ công sau khi lấy số.

**Prerequisite:** đã có `data/cleaned/file_changes`. Script dùng lại `run_once` của
`benchmark_skew.py`.

---

### 6.9. `metrics.py` — thư viện churn và `file_week`

**Vai trò.** Chứa phép biến đổi DataFrame thuần, không đọc/ghi file, không phụ thuộc
streaming. Được dùng bởi `build_metrics`, `entropy` và `benchmark_skew`.

**Constant:**

- `FILE_CHANGE_COLUMNS`: danh sách cột bắt buộc của `file_changes` sạch.
- `FILE_WEEK_BASE_COLUMNS`: cột `file_week` trước khi gắn entropy.
- `FILE_WEEK_COLUMNS`: cột `file_week` cuối cùng, gồm `entropy_contrib`.

**Hàm public:**

| Hàm | Việc làm |
|---|---|
| `validate_repo_name(repo)` | Kiểm tra tên repo khớp `^[A-Za-z0-9._-]+$` |
| `list_cleaned_repos(root)` | Liệt kê các thư mục `repo=*` đã sắp xếp |
| `read_file_changes(spark, root, repo=None, start_week=None, end_week=None)` | Đọc và chuẩn hóa `file_changes`; tự suy ra `week_start` nếu thiếu; lọc theo repo/tuần |
| `deduplicate_file_changes(df)` | Bỏ trùng theo `(repo, commit_hash, file_path)` |
| `validate_file_changes(df, raise_on_error=True)` | Kiểm tra NULL/âm, `week_start` không phải thứ Hai, `author_date` ngoài tuần, path rỗng, commit NULL; trả về bộ đếm |
| `build_file_week(df)` | Gộp theo `(repo, week_start, file_path)`; tính `churn_abs`, `churn_rel`, `churn_count`, `n_authors`, LOC cuối tuần, commit cuối tuần |
| `assert_unique_file_week(df)` | Ném lỗi nếu khóa `(repo, week_start, file_path)` bị trùng |
| `collect_file_week_quality(df)` | Đếm `loc_null`, `loc_negative`, `loc_zero`, `churn_rel_null`, tổng churn |

**Quy ước quan trọng:** `build_file_week` không lọc `churn_abs = 0` và không thay NULL bằng 0.
`churn_rel` chỉ được tính khi `loc_valid` và `loc_after_week_end > 0`.

---

### 6.10. `entropy.py` — thư viện entropy

**Vai trò.** Tính entropy chuẩn hóa theo `(repo, week_start)` từ `file_week`; gắn
`entropy_contrib` cho từng file; validate miền giá trị.

**Hàm public:**

| Hàm | Việc làm |
|---|---|
| `compute_entropy(file_week, salt_buckets=0)` | Trả về DataFrame `repo_week_entropy` với `n_files`, `total_churn`, `entropy_raw`, `entropy_norm` |
| `attach_entropy_contrib(file_week, entropy)` | Join tổng churn và thêm `entropy_contrib = -p*log2(p)`; NULL nếu không đóng góp |
| `validate_entropy(entropy)` | Đếm NULL/NaN/Infinity, tuần 0 file, tuần 1 file; ném lỗi nếu giá trị ngoài `[0, 1]` |

**Salt:** khi `salt_buckets > 0`, churn được cộng dồn theo salt trước rồi mới tính entropy;
không tính entropy riêng từng salt rồi lấy trung bình. Mặc định `0` (tắt).

**Quy ước:** `n = 0 → entropy_norm = NULL`; `n = 1 → 0`; `n > 1 → H/log2(n)`. Sai số floating
cực nhỏ được kẹp về biên; sai lệch thật bị `validate_entropy` chặn.

---

### 6.11. `path_rules.py` — chuẩn hóa và lọc path

**Vai trò.** Bảo đảm `loc.py` và `cleaning.py` dùng **cùng một** phép chuẩn hóa
`file_path`; nếu lệch, khóa join `(repo, commit_hash, file_path)` sẽ không khớp.

**Hàm public:**

| Hàm | Việc làm |
|---|---|
| `normalize_file_path(df)` | Trim, bỏ tiền tố `./`, gộp nhiều dấu `/` thành một |
| `build_not_ignored_path_condition(rules)` | Tạo điều kiện loại binary extension, thư mục sinh tự động, lockfile |
| `filter_ignored_paths(df, rules)` | Áp điều kiện trên vào DataFrame |

File này không đọc/ghi dữ liệu; rule được truyền từ `config/cleaning_rules.yaml`.

---

### 6.12. `spark.py` — factory SparkSession

**Vai trò.** Tạo SparkSession thống nhất cho mọi job, đặt thư mục tạm trong project và cấu
hình mặc định cho máy 16 GB RAM.

**Hàm public:**

| Hàm | Việc làm |
|---|---|
| `configure_console_encoding()` | Ép stdout/stderr sang UTF-8 để log tiếng Việt không lỗi trên Windows |
| `create_spark_session(...)` | Tạo/cấu hình SparkSession |

**Tham số `create_spark_session`:**

| Tham số | Mặc định | Ý nghĩa |
|---|---|---|
| `app_name` | `churn-data-processing` | Tên ứng dụng trên Spark UI |
| `driver_memory` | `4g` | Bộ nhớ driver |
| `shuffle_partitions` | `8` | `spark.sql.shuffle.partitions` |
| `master` | `local[*]` | Master Spark |
| `local_dir` | `data/_spark_tmp` | `spark.local.dir` và `java.io.tmpdir` |
| `warehouse_dir` | `data/_spark_warehouse` | `spark.sql.warehouse.dir` |
| `extra_configs` | `None` | Dict config áp dụng **sau** cấu hình mặc định |

Cấu hình mặc định đáng chú ý: UTC, AQE bật, ZSTD, vectorized Parquet reader, dynamic partition
overwrite, output committer v2. `extra_configs` được dùng bởi benchmark để bật/tắt AQE, Spark
UI và event log mà không đổi hành vi pipeline thường.

---

### 6.13. `__init__.py`

Chỉ chứa docstring `"""Tầng xử lý dữ liệu Big Data bằng PySpark."""`, đánh dấu `processing` là
package để chạy `python -m processing.<module>`. Không có logic.

---

### 6.14. `requirements.txt`

| Gói | Vai trò |
|---|---|
| `pyspark>=4.0.0` | Engine xử lý phân tán |
| `pyyaml>=6.0` | Đọc `config/cleaning_rules.yaml` và `config/repos.yaml` |
| `pytest>=8.0.0` | Chạy test |

**Thiếu so với import thực tế:** `pandas` (dùng trong `report_data.py`, `verify_metrics.py`)
và `pyarrow` (dùng trong `verify_metrics.py`) chưa được khai báo. Cài thêm như mục 3.2 nếu
môi trường chưa có.

---

### 6.15. `metrics_job/` — runner MET-01

Package `processing.metrics_job` nối các transform sẵn có vào pipeline đích:

- `runner.py` — đọc `file_changes` từ ClickHouse (`FINAL`) hoặc `data/cleaned`;
  dedupe/validate; `build_file_week` + `compute_entropy`; `attach_entropy_contrib`;
  `attach_delete_ratio` (DEC-22); ghi `file_week_metrics`/`repo_week_entropy` qua
  `storage.clickhouse.sink` mode `replace_scope` với scope `(repo, week_start)`;
  xuất quality JSON/Parquet tùy chọn.
- Không watermark, không finalize tuần (DEC-23); late event/correction xử lý bằng
  recompute scope ở lần chạy sau.
- `delete_ratio = sum(deleted_lines)/churn_abs`, NULL khi `churn_abs=0` (DEC-22).
- `cli.py` — entry point `python -m processing.metrics_job`.

```powershell
# Đọc ClickHouse file_changes FINAL và ghi lại ClickHouse
& $py -m processing.metrics_job --repo sqlite_sqlite \
  --start-week 2026-01-05 --end-week 2026-01-26 \
  --source-version 2026-12-11T00:00:00Z

# Đọc Parquet, không ghi ClickHouse, xuất Parquet + quality JSON
& $py -m processing.metrics_job --source parquet --repo sqlite_sqlite \
  --no-clickhouse --output-parquet-root data/metrics \
  --metadata-path data/metrics/_meta/met01.json
```

Exit code: `0` thành công; `1` lỗi dữ liệu/validation/ClickHouse; `2` tham số CLI sai.

---

## 7. Quy trình chạy end-to-end

Ví dụ cho một repo, chạy từ thư mục gốc:

```powershell
$py = ".\processing\.venv\Scripts\python.exe"

# 1. Tính LOC từ parquet thô
& $py -m processing.loc --repo sqlite_sqlite --driver-memory 6g

# 2. Kiểm tra LOC (tùy chọn)
& $py -m processing.verify_loc --repo sqlite_sqlite --git-sample 100

# 3. Làm sạch dữ liệu
& $py -m processing.cleaning --repo sqlite_sqlite --driver-memory 6g

# 4. Build metrics
& $py -m processing.build_metrics --repo sqlite_sqlite --driver-memory 6g

# 5. Kiểm chứng metrics độc lập
& $py -m processing.verify_metrics --repo sqlite_sqlite

# 6. Xuất báo cáo
& $py -m processing.report_data
```

Chạy toàn bộ repo:

```powershell
& $py -m processing.loc --driver-memory 6g
& $py -m processing.cleaning --driver-memory 6g
& $py -m processing.build_metrics --driver-memory 6g
& $py -m processing.verify_metrics --repo sqlite_sqlite
& $py -m processing.report_data
```

Benchmark (không bắt buộc, không sửa metrics chính thức):

```powershell
& $py -m processing.benchmark_skew --repeats 3 --measure-write
& $py -m processing.benchmark_layout --repo sqlite_sqlite
& $py -m processing.report_data
```

Gợi ý thứ tự: chạy `benchmark_skew` trước `report_data` để báo cáo có bảng hiệu năng; chạy
`benchmark_layout` riêng và đưa `write_layout_scoped.json` vào báo cáo nếu cần.

---

## 8. Spark Structured Streaming (STR-01)

`processing.streaming` đọc topic `commits.raw`, validate envelope/payload theo
`contracts/kafka-event-contract.md`, dedupe và ghi `file_changes` vào ClickHouse qua
`storage.clickhouse.sink` (mode `append_new`).

### 8.1. Hành vi

- Envelope: `event_type` ∈ {`commit`, `file_change`}, `schema_version=1`, `repo_id` bắt buộc.
- Record lỗi (JSON hỏng, sai version/type, thiếu khóa, `file_path` rỗng, `committed_at` sai,
  `added/deleted` NULL hoặc âm) được ghi vào
  `data/streaming_quarantine/batch_id=<id>/` dạng JSON; không làm chết query.
- `file_change` hợp lệ: dedupe theo `(repo, commit_hash, file_path)` trong micro-batch.
- `commit` event: chỉ đếm/log; nhãn `is_bugfix` được xử lý tách biệt ở `processing.ml` và xuất ra Parquet `data/labels/commit_labels/` (DEC-24).
- Không dùng watermark, không finalize tuần (DEC-21). Event sửa cùng khóa không được cập nhật
  bởi STR-01; scoped recompute/upsert xử lý sau.
- `batch_id` ghi ledger: `spark:<query_name>:<batchId>`; scope theo các tháng có trong batch.
- Sink lỗi → batch fail, checkpoint không tiến; Spark retry. Sink idempotent theo batch/khóa.
- `committed_at` giữ chuỗi ISO-8601 UTC đến sink để tránh lệch múi giờ của Spark trên Windows.

### 8.2. Cách chạy

Chạy một lần rồi dừng (`availableNow`) — phù hợp kiểm thử/backfill nhỏ:

```powershell
.\processing\.venv\Scripts\python.exe -m processing.streaming --once
```

Chạy liên tục:

```powershell
.\processing\.venv\Scripts\python.exe -m processing.streaming --trigger-interval "10 seconds"
```

Lần đầu, Spark tự tải Kafka connector qua Maven (`spark.jars.packages`). Nếu đã cấu hình
connector sẵn, dùng `--no-spark-packages`.

### 8.3. Cấu hình

| Biến/Tham số | Mặc định | Mô tả |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` / `--bootstrap-servers` | `localhost:9092` | Broker |
| `KAFKA_TOPIC` / `--topic` | `commits.raw` | Topic nguồn |
| `STREAM_STARTING_OFFSETS` / `--starting-offsets` | `earliest` | `earliest`/`latest` |
| `CHECKPOINT_DIR` / `--checkpoint-dir` | `data/checkpoints/streaming/file_changes` | Checkpoint |
| `STREAM_QUARANTINE_DIR` / `--quarantine-dir` | `data/streaming_quarantine` | Record lỗi |
| `STREAM_TRIGGER_INTERVAL` / `--trigger-interval` | `10 seconds` | Trigger processing-time |
| `STREAM_QUERY_NAME` / `--query-name` | `file_changes_ingest` | Tên query + ledger prefix |
| `STREAM_MAX_OFFSETS_PER_TRIGGER` / `--max-offsets-per-trigger` | — | Giới hạn offset/batch |
| `STREAM_FAIL_ON_DATA_LOSS` / `--fail-on-data-loss` | `false` | Kafka `failOnDataLoss` |
| `CLICKHOUSE_*` | `localhost:8123`, DB `default` | Client sink (HTTP) |
| `--once` | tắt | Dùng `trigger(availableNow=True)` |
| `--spark-packages` / `--no-spark-packages` | connector theo `pyspark.__version__` | Tải/bỏ tải connector |

Exit code: `0` dừng bình thường, `1` lỗi runtime (Spark/Kafka/ClickHouse), `2` lỗi cấu hình/CLI.

### 8.4. Kiểm thử streaming

```powershell
.\processing\.venv\Scripts\python.exe -m pytest tests\processing\test_streaming.py -q
$env:STREAM_INTEGRATION="1"
.\processing\.venv\Scripts\python.exe -m pytest tests\processing\test_streaming_integration.py -q
```

Test integration phải chạy **riêng** (không chung process với `test_streaming.py`) vì cần
SparkSession có Kafka connector. Test tạo topic/database tạm và xóa sau khi chạy.

---

## 9. Kiểm thử

Chạy test của processing:

```powershell
& $py -m pytest tests\processing -q
```

Chạy test tích hợp (tự bỏ qua nếu chưa có dữ liệu):

```powershell
& $py -m pytest tests\integration -q
```

Chạy toàn bộ:

```powershell
& $py -m pytest -q
```

Bộ test hiện có:

| File | Phạm vi |
|---|---|
| `tests/processing/test_metrics.py` | `build_file_week`, `churn_rel`, validate, đọc cleaned |
| `tests/processing/test_entropy.py` | Công thức entropy, `n = 0/1`, salt, `entropy_contrib` |
| `tests/processing/test_cleaning.py` | Rule lọc, join LOC, roundtrip Parquet |
| `tests/processing/test_loc.py` | Đánh số forest, first-parent, LOC âm |
| `tests/processing/test_build_metrics.py` | Full build idempotent, scoped build |
| `tests/processing/test_benchmark_skew.py` | Parse event log, salting gate |
| `tests/processing/test_report_data.py` | Aggregate entropy/churn, xuất benchmark |
| `tests/processing/test_streaming.py` | Parse/validate/dedupe event, foreachBatch + quarantine |
| `tests/processing/test_streaming_integration.py` | Kafka → Spark → sink giả/ClickHouse (gate env) |
| `tests/integration/test_metrics_sqlite.py` | So sánh Spark với pandas trên `sqlite_sqlite` |

Kết quả đã chạy sau STR-01:

- `tests/processing/test_streaming.py` → **11 passed**.
- `tests/processing/test_streaming_integration.py` với `STREAM_INTEGRATION=1` → **2 passed**
  (Kafka → Spark → sink giả + Kafka → Spark → ClickHouse thật).
- Bộ processing cũ (metrics/entropy/cleaning/loc/build_metrics/benchmark/report) chưa chạy lại
  toàn bộ trong cùng lần; `tests/integration/test_metrics_sqlite.py` vẫn tự skip nếu thiếu dữ liệu.

---

## 10. Ghi chú vận hành

### 10.1. Chạy lại an toàn

| Bước | Cơ chế |
|---|---|
| `loc` | Bỏ qua repo đã có `_SUCCESS`; dùng `--force` để ghi đè; ghi qua `_partial` rồi rename |
| `cleaning` | Dynamic partition overwrite: chỉ thay partition của repo đang chạy |
| `build_metrics` full | Ghi `_staging/<run_id>`; chỉ thay thế đích khi mọi repo thành công |
| `build_metrics` scoped | Ghi đè đúng partition tuần của `file_week`; thay toàn bộ `repo=<id>` của entropy |
| `report_data` | Ghi đè file CSV/JSON trong `data/reports` |
| `verify_*` | Chỉ ghi file JSON trong `_meta`, không sửa dữ liệu chính |

### 10.2. Dung lượng và bộ nhớ

- `loc` mặc định yêu cầu còn ít nhất **8 GB** trống; `build_metrics` yêu cầu **5 GB**.
  Dùng `--min-free-gb` để hạ ngưỡng khi cần, nhưng phải theo dõi dung lượng thật.
- Mỗi job xử lý tuần tự từng repo để tránh nạp toàn bộ lịch sử vào RAM.
- Khi chạy song song nhiều repo bằng nhiều process, giảm `--cores` và `--driver-memory` cho
  từng process để tránh tranh chấp RAM/CPU.
- `benchmark_skew` chạy nhiều SparkSession tuần tự; không chạy song song với job build chính
  trên cùng máy nếu muốn số đo ổn định.

### 10.3. Tuần và múi giờ

- `week_start` là thứ Hai theo lịch ISO, tính theo UTC.
- `build_metrics` và `benchmark_skew` **từ chối** ngày không phải thứ Hai.
- `cleaning` suy ra tuần từ `author_date`; không nhận tham số tuần.
- `benchmark_layout` không validate thứ Hai, nhưng nên truyền thứ Hai để nhất quán.

### 10.4. Salting

Mặc định `salt_buckets = 0`. Chỉ bật khi benchmark chứng minh có skew thật:

- stage chậm nhất có tỷ lệ duration max/median > 3,
- tỷ lệ records max/median > 10,
- có spill > 0.

Nếu chỉ muốn thử nghiệm, chạy `build_metrics --salt-buckets 4` trên một repo nhỏ trước; kết quả
entropy vẫn đúng vì churn được cộng dồn theo salt trước khi tính.

### 10.5. Windows

- Dùng đường dẫn POSIX khi đọc/ghi trong code; các script đã xử lý bằng `as_posix()`.
- Console được cấu hình UTF-8 để log tiếng Việt không lỗi.
- Nếu gặp lỗi `java.io.tmpdir` hoặc khóa file, kiểm tra `data/_spark_tmp` và
  `data/_spark_warehouse`; có thể xóa khi không có job chạy.

### 10.6. Exit code

- `verify_metrics` trả `1` khi có mismatch.
- Các CLI còn lại ném exception và trả exit code khác 0 khi lỗi dữ liệu/IO.
- `verify_loc` tiếp tục các repo khác rồi mới báo lỗi tổng hợp; kiểm tra từng file JSON trong
  `_meta` để biết repo nào lỗi.

---

## 11. Lỗi thường gặp

| Triệu chứng | Nguyên nhân | Cách xử lý |
|---|---|---|
| `ModuleNotFoundError: No module named 'processing'` | Chạy sai thư mục hoặc chạy file trực tiếp | Chạy từ thư mục gốc bằng `python -m processing.<module>` |
| `JAVA_HOME is not set` / không tìm thấy Java | Chưa cài JDK 17+ | Cài JDK, đặt `JAVA_HOME`, mở terminal mới |
| `Không tìm thấy thư mục loc` | Chưa chạy `processing.loc` | Chạy `loc` trước hoặc dùng `cleaning --no-loc` |
| `FileExistsError: ... đã tồn tại` khi chạy loc | Repo đã có `_SUCCESS` | Dùng `--force` nếu thật sự muốn tính lại |
| `--start-week phải là thứ Hai` | Truyền ngày giữa tuần | Dùng ngày thứ Hai, ví dụ `2026-01-05` |
| `MetricsValidationError` | Dữ liệu vi phạm quy ước (tuần, author_date, path, NULL) | Xem log/JSON quality; sửa nguồn hoặc bỏ `--strict` để tiếp tục |
| `ModuleNotFoundError: pandas/pyarrow` | Môi trường thiếu gói | Cài `pandas pyarrow` như mục 3.2 |
| `Bỏ qua benchmark: chưa có benchmark.json` | Chưa chạy benchmark | Chạy `benchmark_skew` hoặc bỏ qua nếu không cần |
| `Không tìm thấy event log` | Spark event log không bật hoặc sai đường dẫn | Kiểm tra `--benchmark-root` và quyền ghi |
| Kết quả `churn_rel` toàn NULL | Chạy `cleaning --no-loc` hoặc thiếu loc | Chạy `loc` rồi cleaning lại |
| `verify_metrics` báo mismatch | Dữ liệu metrics cũ, build lỗi, hoặc cleaned thay đổi | Build lại metrics rồi verify lại; đọc chi tiết cột mismatch |

---

## 12. Phạm vi không thuộc module

Các việc sau **không** do `processing/` đảm nhiệm:

- Clone/fetch repo, chạy `git log`, parse raw log → thuộc `ingestion/`.
- Producer Kafka → thuộc `ingestion/kafka_producer` (KFK-01). Consumer streaming nằm ở
  `processing.streaming`; watermark/finalize tuần cho metrics đã chốt **không dùng** (DEC-23);
  late event xử lý bằng recompute scoped qua `processing.metrics_job`.
- Định nghĩa schema/bảng và ghi ClickHouse trực tiếp → thuộc `storage/`; `processing.streaming`
  chỉ gọi `storage.clickhouse.sink`.
- Huấn luyện mô hình, tính điểm rủi ro → thuộc `processing/ml/` (`ML-01..ML-04`), chạy chế độ batch.
- API và giao diện → thuộc `api/` và `frontend/`.

---

## 13. Tài liệu liên quan

- `ingestion/README.md` — kiến trúc parser và hợp đồng dữ liệu đầu vào.
- `docs/Phan_tich_thiet_ke_he_thong.md` — tài liệu phân tích thiết kế và kết quả kiểm thử hệ thống.
- `README.md` — kiến trúc tổng thể dự án.
- `config/cleaning_rules.yaml` — quy tắc lọc dữ liệu.
- `config/repos.yaml` — danh sách repo và đường dẫn local dùng cho `verify_loc --git-sample`.
- `docs/agent-tasks/data-pipeline/contracts/kafka-event-contract.md` — envelope hai loại event.
- `docs/agent-tasks/data-pipeline/contracts/clickhouse-sink-contract.md` — sink idempotent.
- `storage/clickhouse/README.md` — DDL, sink, ledger/staging.

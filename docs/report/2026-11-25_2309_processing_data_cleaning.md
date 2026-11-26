# Báo cáo kỹ thuật: Hiện thực tầng làm sạch dữ liệu sau Parser (`churn-parser`)

- **Ngày thực hiện:** 25/11/2026
- **Module:** `processing`
- **Môi trường:** Virtualenv cục bộ `processing/.venv`
- **Tác vụ:** Làm sạch dữ liệu mã nguồn bằng PySpark DataFrame API (`FR-04`, `FR-06`, `Veracity`)
- **Tác giả:** Bùi Thế Sơn

---

## 1. Bối cảnh và Mục tiêu

Theo tài liệu [Phan_tich_thiet_ke_he_thong.md](file:///D:/Source_Code/Project/do_an/github_analyst/docs/Phan_tich_thiet_ke_he_thong.md) (yêu cầu `FR-04`, `FR-06`, bảng 1.2 đặc trưng `Veracity`), dữ liệu lịch sử Git chứa rất nhiều nhiễu: tệp nhị phân, thay đổi chỉ về khoảng trắng, merge commits, tệp sinh tự động (lockfile, vendor, thư viện bên thứ ba), tài khoản bot và bản ghi trùng lặp.

Trong khi đó, công cụ [churn-parser](file:///D:/Source_Code/Project/do_an/github_analyst/ingestion/scripts/parser/README.md) (Rust) được thiết kế theo nguyên tắc:
- Chỉ đảm nhận parse byte streaming tốc độ cao và chuẩn hóa thời gian UTC/`week_start`.
- **Không thực hiện lọc nhiễu hay suy diễn nghiệp vụ** (giữ nguyên tệp nhị phân dưới dạng `added_lines = NULL, deleted_lines = NULL`, giữ nguyên commit rác `1970` hoặc tương lai `2030/2037`, giữ nguyên lockfile và tài khoản bot).

Do đó, một tầng xử lý làm sạch dữ liệu trung gian trước khi tính toán độ đo Code Churn, Entropy, phân loại `is_bugfix` và huấn luyện mô hình xếp hạng rủi ro là bắt buộc.

---

## 2. Các quy tắc làm sạch dữ liệu & Quyết định kỹ thuật

Toàn bộ quy tắc làm sạch được tách thành file cấu hình [config/cleaning_rules.yaml](file:///D:/Source_Code/Project/do_an/github_analyst/config/cleaning_rules.yaml), bao gồm:

### 2.1. Loại bỏ tệp nhị phân (`binary files`)
- **Quy ước từ parser:** Rust parser ghi `added_lines IS NULL OR deleted_lines IS NULL` đối với tệp nhị phân (dấu hiệu Git `-\t-\t`).
- **Xử lý:** Lọc bỏ mọi bản ghi có `added_lines IS NULL` hoặc `deleted_lines IS NULL`.
- **Bổ sung phòng thủ:** Lọc theo danh sách phần mở rộng nhị phân phổ biến (`.png`, `.jpg`, `.pdf`, `.zip`, `.exe`, `.so`, `.wasm`, `.jar`, `.ttf`, v.v.).

### 2.2. Loại bỏ tệp sinh tự động, vendor và lockfile
- **Nguyên nhân:** Các tệp lockfile (như `package-lock.json`, `Cargo.lock`) hoặc thư mục `node_modules/`, `vendor/` thường phát sinh hàng nghìn đến hàng chục nghìn dòng thay đổi trong một commit duy nhất, làm méo mó nghiêm trọng độ đo Code Churn và phân tán giả tạo Entropy.
- **Xử lý:**
  - Lọc theo thư mục: `node_modules`, `vendor`, `third_party`, `3rdparty`, `dist`, `build`, `target`, `out`, `.next`, `coverage`, `__pycache__`, `.venv`.
  - Lọc theo tên file lock: `package-lock.json`, `yarn.lock`, `pnpm-lock.yaml`, `cargo.lock`, `poetry.lock`, `pipfile.lock`, `go.sum`, `composer.lock`, `gemfile.lock`.
  - Lọc theo hậu tố minified / code generation: `*.min.js`, `*.min.css`, `*.bundle.js`, `*.map`, `*.pb.go`, `*_pb2.py`.

### 2.3. Loại bỏ tài khoản Bot
- **Nguyên nhân:** Các bot tự động (Dependabot, Renovate, GitHub Actions, Codecov...) thường xuyên tạo commit nâng cấp thư viện, gây nhiễu phân tích hành vi của con người và số lượng tác giả (`n_authors`).
- **Xử lý:** Lọc dựa trên chuỗi con trong `author_name` hoặc `author_email` (không phân biệt hoa/thường): `[bot]`, `dependabot`, `renovate`, `greenkeeper`, `snyk-bot`, `github-actions`, `codecov`, `mergify`, `allcontributors`, `release-please`, `pre-commit-ci`, `buildbot`.

### 2.4. Loại bỏ thay đổi 0 dòng & thay đổi khoảng trắng
- **Thay đổi 0 dòng:** Lọc `~((added_lines == 0) & (deleted_lines == 0))` (thường do `chmod` phân quyền tệp hoặc commit rỗng).
- **Thay đổi khoảng trắng:** `extract_commits.py` hiện tại không truyền cờ `-w` (`--ignore-all-space`) vào `git log`, do đó giữ nguyên và ghi nhận giới hạn này như đã thống nhất trong phân tích hệ thống.

### 2.5. Xử lý Outlier thời gian (`author_date`)
- **Nguyên nhân học thuật:** Lịch sử Git thực tế tồn tại các commit lỗi timestamp như `1970-01-01` (epoch 0 do máy trạm chưa cài đặt đồng hồ hệ thống) hoặc mốc tương lai như `2030`, `2037`. Nếu giữ lại sẽ:
  1. Tạo ra các tuần "ma" rải rác cách nhau hàng chục năm trên biểu đồ chuỗi thời gian (time-series) của Entropy và Churn.
  2. Phá vỡ cơ chế chia cửa sổ huấn luyện và kiểm thử theo thời gian (temporal split) của mô hình học máy Spark MLlib.
- **Ngưỡng áp dụng:** Chọn `min_date = 1990-01-01T00:00:00Z` và `max_date = current_timestamp()`. Ngưỡng `1990` đảm bảo không xóa nhầm các commit lịch sử hợp lệ từ thời kỳ chuyển đổi CVS/SVN sang Git của các dự án lớn như PostgreSQL (1996), Mozilla Firefox (1998), SQLite (2000), LLVM (2000).

### 2.6. Chuẩn hóa đường dẫn và định danh tác giả
- `author_email`: Chuẩn hóa `lower(trim(author_email))` để gom nhóm tác giả chính xác trong `n_authors` và `daily_activity`.
- `file_path`: Chuẩn hóa loại bỏ tiền tố `./` thừa và gộp các dấu `//` thành `/`.

### 2.7. Khử trùng lặp (`Deduplication`, `FR-06`)
- Áp dụng `dropDuplicates(["repo", "commit_hash", "file_path"])` cho `file_changes`.
- Áp dụng `dropDuplicates(["repo", "commit_hash"])` cho `commits`.

### 2.8. Loại bỏ commit rỗng (`Empty Commits`)
- Sau khi lọc `file_changes`, những commit không còn bất kỳ thay đổi tệp hợp lệ nào sẽ bị loại bỏ hoàn toàn khỏi bảng `commits` thông qua phép nối `left_semi join`.

---

## 3. Hiện thực PySpark & Tối ưu hóa hiệu năng

Mã nguồn được đóng gói tại [processing/cleaning.py](file:///D:/Source_Code/Project/do_an/github_analyst/processing/cleaning.py), chạy với virtualenv cục bộ [processing/.venv](file:///D:/Source_Code/Project/do_an/github_analyst/processing/.venv).

### 3.1. Phạm vi hàm xử lý học thuật Big Data
- Sử dụng hoàn toàn **PySpark DataFrame API** và Catalyst Optimizer:
  - Phép lọc: `filter()`, toán tử bitwise `&`, `|`, `~`.
  - Chuỗi và mảng: `F.regexp_replace`, `F.trim`, `F.lower`, `F.split`, `F.arrays_overlap`, `F.element_at`, `F.size`.
  - Thời gian: `F.to_timestamp`, `F.current_timestamp`, `F.date_trunc`, `F.date_format`, `F.year`.
  - Khử trùng lặp và quan hệ: `dropDuplicates()`, `join(how="left_semi")`.
- **Tuyệt đối không dùng Python UDF**: Giữ toàn bộ luồng thực thi bên trong JVM/Tungsten engine, tránh chi phí tuần tự hóa (serialization overhead) giữa Python worker và Java runtime.

### 3.2. Tối ưu hóa cho cấu hình phần cứng & Khắc phục lỗi môi trường Windows
- **Cô lập môi trường Python (`processing/.venv`):**
  - Khởi tạo virtualenv cục bộ từ [processing/requirements.txt](file:///D:/Source_Code/Project/do_an/github_analyst/processing/requirements.txt) (`pyspark`, `pyyaml`, `pytest`).
  - Thiết lập trực tiếp `os.environ["PYSPARK_PYTHON"] = sys.executable` và `os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable` ngay ở dòng đầu file code để xử lý triệt để đường dẫn Python có khoảng trắng (`D:\Program Files\...`).
- **Xử lý lỗi Hadoop Windows và Parquet Schema:**
  - Thay vì dùng glob chuỗi với dấu backslash `\` (bị Hadoop FileSystem coi là ký tự escape dẫn đến `FileNotFoundException`), sử dụng `pathlib.Path.glob()` và chuyển thành danh sách file POSIX `/` an toàn.
  - Đọc trực tiếp danh sách file mà không dùng `basePath`, giải quyết triệt để cảnh báo xung đột `[COLUMN_ALREADY_EXISTS] The column repo already exists`.
- **Cấu hình SparkSession tối ưu (RAM 16 GB, RTX 3050):**
  - `spark.driver.memory = 4g`: Phân bổ an toàn, chừa 12 GB RAM cho hệ điều hành và các tiến trình nền.
  - `spark.sql.shuffle.partitions = 8`: Phù hợp với số lõi CPU máy cá nhân, tránh tạo 200 partition shuffle mặc định.
  - `spark.sql.adaptive.enabled = true` (AQE): Tự động tối ưu hóa kích thước partition tại runtime.
  - `spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version = 2`: Tối ưu hóa tốc độ ghi Parquet trên Windows.
- **Xử lý batch theo từng repository và gom partition:**
  - Không đọc gộp các repo cùng lúc.
  - Sử dụng `.repartition(8, "repo", "year", "week_start")` trước khi ghi để gom dữ liệu cùng tuần vào chung executor thread, giải quyết triệt để lỗi "too many small files" và ngăn tràn bộ nhớ khi ghi Parquet.

---

## 4. Cấu trúc thư mục Parquet đầu ra

Dữ liệu sạch được ghi vào thư mục:
`data/data đã clean/`
- Chuẩn định dạng: **Apache Parquet**, nén **ZSTD** level mặc định.
- Cấu trúc thư mục kế thừa partition chuẩn của hệ thống:
  ```text
  data/data đã clean/
  ├── commits/
  │   └── repo=<repo_id>/
  │       └── year=YYYY/
  │           └── week_start=YYYY-MM-DD/
  │               └── *.parquet
  └── file_changes/
      └── repo=<repo_id>/
          └── year=YYYY/
              └── week_start=YYYY-MM-DD/
                  └── *.parquet
  ```

---

## 5. Kết quả kiểm thử và Thực nghiệm

### 5.1. Kiểm thử tự động (`Unit Tests`)
File kiểm thử [tests/processing/test_cleaning.py](file:///D:/Source_Code/Project/do_an/github_analyst/tests/processing/test_cleaning.py) chạy bằng virtualenv `processing/.venv`:
```powershell
.\processing\.venv\Scripts\python.exe -m pytest tests/processing/test_cleaning.py -v
```
**Kết quả:**
```text
tests/processing/test_cleaning.py::test_clean_dataset_filters_noise_and_normalizes PASSED [ 50%]
tests/processing/test_cleaning.py::test_clean_dataset_parquet_roundtrip PASSED [100%]
============================== 2 passed in 22.06s ==============================
```

### 5.2. Chạy thực nghiệm trên repository `sqlite_sqlite`
- **Tập dữ liệu thô (raw Parquet):** `34.028` commits | `152.950` file changes
- **Tập dữ liệu sau làm sạch (`data/data đã clean`):**
  - `commits` sạch: `34.025`
  - `file_changes` sạch: `152.393`
  - `null_lines` và `zero_churn`: **0**

### 5.3. Chạy thực nghiệm trên repository quy mô lớn `godotengine_godot`
- **Quy mô:** Đọc và làm sạch **669 partition fragments** (lịch sử từ 2013 đến 2026).
- **Thời gian xử lý:** ~**1 phút 4 giây** trên máy cá nhân 16 GB RAM.
- **Tập dữ liệu sau làm sạch (`data/data đã clean`):**
  - `commits` sạch: **123.369**
  - `file_changes` sạch: **1.005.987** (hơn 1 triệu bản ghi)
  - `null_lines`: **0**
  - `zero_churn`: **0**
  - Mốc `author_date`: từ `2013-04-10 13:06:40` đến `2026-11-21 21:51:10` (hoàn toàn sạch sẽ, không có outlier).

---

## 6. Hướng dẫn vận hành

1. **Kích hoạt virtualenv hoặc chạy trực tiếp qua `processing/.venv`:**
   - Chạy làm sạch cho toàn bộ 10 repository:
     ```powershell
     .\processing\.venv\Scripts\python.exe -m processing.cleaning
     ```
   - Chạy làm sạch cho một hoặc nhiều repository cụ thể:
     ```powershell
     .\processing\.venv\Scripts\python.exe -m processing.cleaning --repo godotengine_godot
     .\processing\.venv\Scripts\python.exe -m processing.cleaning --repo sqlite_sqlite
     ```
   - Chạy bộ kiểm thử tự động:
     ```powershell
     .\processing\.venv\Scripts\python.exe -m pytest tests/processing/test_cleaning.py -v
     ```

## 7 Thống kê sau clean
### So sánh trước, sau clean

|                  | commits   | file_changes |
|------------------|-----------|--------------|
| trước            | 5,304,938 | 35,235,050   |
| sau              | 5,079,946 | 29,990,198   |
| số dòng thay đổi | -224,992  | -5,244,852   |

---



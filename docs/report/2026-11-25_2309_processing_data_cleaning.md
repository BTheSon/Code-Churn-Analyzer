# Báo cáo kỹ thuật: Hiện thực tầng làm sạch dữ liệu sau Parser (`churn-parser`)

- **Ngày thực hiện:** 25/11/2026
- **Module:** `processing`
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

Mã nguồn được đóng gói tại [processing/cleaning.py](file:///D:/Source_Code/Project/do_an/github_analyst/processing/cleaning.py).

### 3.1. Phạm vi hàm xử lý học thuật Big Data
- Sử dụng hoàn toàn **PySpark DataFrame API** và Catalyst Optimizer:
  - Phép lọc: `filter()`, toán tử bitwise `&`, `|`, `~`.
  - Chuỗi và mảng: `F.regexp_replace`, `F.trim`, `F.lower`, `F.split`, `F.arrays_overlap`, `F.element_at`, `F.size`.
  - Thời gian: `F.to_timestamp`, `F.current_timestamp`.
  - Khử trùng lặp và quan hệ: `dropDuplicates()`, `join(how="left_semi")`.
- **Tuyệt đối không dùng Python UDF**: Giữ toàn bộ luồng thực thi bên trong JVM/Tungsten engine, tránh chi phí tuần tự hóa (serialization overhead) giữa Python worker và Java runtime.

### 3.2. Tối ưu hóa cho cấu hình phần cứng (RAM 16 GB, Intel 11th, RTX 3050)
- **Cấu hình SparkSession:**
  - `spark.driver.memory = 4g`: Phân bổ an toàn, chừa 12 GB RAM cho hệ điều hành và các tiến trình nền.
  - `spark.sql.shuffle.partitions = 8`: Phù hợp với số lõi CPU máy cá nhân, tránh tạo 200 partition shuffle mặc định gây lãng phí tài nguyên và tràn I/O đĩa.
  - `spark.sql.adaptive.enabled = true` (AQE): Tự động tối ưu hóa kích thước partition tại thời điểm runtime.
  - `spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version = 2`: Tối ưu hóa tốc độ commit file Parquet trên Windows local filesystem.
- **Xử lý batch theo từng repository:** Thay vì đọc toàn bộ 10 repository vào bộ nhớ một lúc, chương trình duyệt tuần tự từng repository một để giải phóng bộ nhớ sau mỗi lần ghi.
- **Phân vùng trước khi ghi:** Sử dụng `.repartition(8, "repo", "year", "week_start")` trước khi gọi `.write.partitionBy(...)`. Điều này gom các dòng cùng partition vào chung executor thread, giải quyết triệt để vấn đề "too many small files" và ngăn chặn tràn bộ nhớ khi ghi Parquet.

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
File kiểm thử [tests/processing/test_cleaning.py](file:///D:/Source_Code/Project/do_an/github_analyst/tests/processing/test_cleaning.py) bao phủ toàn bộ các ca kiểm thử:
- `test_clean_dataset_filters_noise_and_normalizes`: Kiểm tra lọc binary (`NULL` lines và extension), zero-churn, vendor/lockfile, tài khoản bot, outlier thời gian (`1970`, `2037`), chuẩn hóa đường dẫn và email, khử trùng lặp và loại bỏ empty commits.
- `test_clean_dataset_parquet_roundtrip`: Kiểm tra ghi và đọc lại từ file Parquet thật có partition.

**Kết quả chạy:**
```text
python -m pytest tests/processing/test_cleaning.py -v
============================= 2 passed in 32.38s ==============================
```

### 5.2. Chạy thực nghiệm trên repository `sqlite_sqlite`
- **Tập dữ liệu thô (raw Parquet):**
  - Số lượng commit: `34.028`
  - Số lượng file changes: `152.950`
- **Tập dữ liệu sau làm sạch (`data/data đã clean`):**
  - Số lượng commit sạch: `34.025` (đã loại 3 commit rác/empty)
  - Số lượng file changes sạch: `152.393` (đã loại 557 bản ghi nhiễu gồm binary, zero-churn, lockfile)
- **Kiểm tra tính toàn vẹn:**
  - `null_lines` (`added_lines` hoặc `deleted_lines` là NULL): **0**
  - `zero_churn` (`0 dòng thêm và 0 dòng xóa`): **0**
  - Mốc `author_date` nhỏ nhất: `2000-05-29 21:15:59`
  - Mốc `author_date` lớn nhất: `2026-11-21 22:00:14`
  - Thời gian xử lý: ~1 phút 40 giây trên máy tính cá nhân.

---

## 6. Hướng dẫn vận hành

1. **Chạy làm sạch cho toàn bộ 10 repository:**
   ```powershell
   python -m processing.cleaning
   ```
2. **Chạy làm sạch cho một hoặc nhiều repository cụ thể:**
   ```powershell
   python -m processing.cleaning --repo sqlite_sqlite
   python -m processing.cleaning --repo godotengine_godot --repo nodejs_node
   ```
3. **Chạy bộ kiểm thử:**
   ```powershell
   python -m pytest tests/processing/test_cleaning.py -v
   ```

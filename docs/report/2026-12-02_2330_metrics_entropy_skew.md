# Báo cáo: churn, entropy chuẩn hóa và tối ưu skew

- **Ngày:** 02–03/12/2026
- **Tác vụ:** `BIGDATA-CHURN-ENTROPY-SKEW` — tính churn tuyệt đối/tương đối, entropy
  chuẩn hóa theo tuần và đo – tối ưu skew khi ghi Parquet.
- **Phạm vi dữ liệu:** `data/cleaned/file_changes`, 9 repo (22.413.362 dòng).
- **Đầu ra:** `data/metrics/file_week`, `data/metrics/repo_week_entropy`,
  `data/reports/*.csv|json`.
- **Trạng thái:** build đầy đủ hoàn tất; kiểm chứng độc lập và benchmark đã chạy.

## 1. Kết luận

1. Pipeline batch đã tạo **13.657.304** hàng `file_week` từ **22.413.362** dòng
   cleaned, tổng churn **3.031.535.558** dòng. Không có dòng trùng lặp, không có
   dòng vi phạm validation.
2. Entropy được tính cho **8.968** cặp `(repo, week_start)`. Không tuần nào có
   `n_files = 0`; **8 tuần** chỉ có một tệp nên `entropy_norm = 0` theo quy ước.
   Toàn bộ giá trị nằm trong `[0, 0.9938]`, không có NULL/NaN/Infinity.
3. `C_rel` có **17,52%** giá trị NULL vì `loc_after <= 0` (2.392.396 tệp có
   `loc_after = 0`, 53 tệp có `loc_after < 0`). NULL được giữ nguyên, không thay
   bằng 0. Phân phối `C_rel` lệch phải rất mạnh (P50 = 0,128; P95 = 2,0;
   max = 36.914), nên báo cáo dùng trung vị/phân vị thay cho trung bình.
4. Tối ưu theo đúng thứ tự yêu cầu: ghi Parquet partition `(repo, week_start)`
   → đo lại → bật AQE và giảm shuffle partition → chỉ cân nhắc salting khi có
   bằng chứng định lượng. Kết quả: wall-clock **315,9 → 46,7 s** (6,76×), task
   chậm nhất **3.438 → 550,5 ms**, shuffle **347,5 → 198,5 MB**, GC
   **25,9 → 7,7 s**; ghi 414 partition chỉ tạo **414 file**. Cổng salting không
   đạt vì spill = 0, nên giữ `salt_buckets = 0`.
5. Kiểm chứng độc lập bằng pandas/pyarrow trên `sqlite_sqlite` cho **0 sai lệch**
   ở cả `file_week` và `repo_week_entropy`.

## 2. Phạm vi và môi trường

### 2.1 Dữ liệu

| Hạng mục | Giá trị |
|---|---:|
| Repo | 9 |
| Dòng cleaned `file_changes` | 22.413.362 |
| Dòng sau khử trùng lặp | 22.413.362 (0 trùng) |
| Hàng `file_week` | 13.657.304 |
| Cặp `(repo, week_start)` | 8.968 |
| Khoảng tuần | 1996-05-13 → 2026-11-16 |
| Tổng `churn_abs` | 3.031.535.558 |

Chín repo: `godotengine_godot`, `kubernetes_kubernetes`, `microsoft_vscode`,
`mozilla-firefox_firefox`, `nodejs_node`, `postgres_postgres`, `sqlite_sqlite`,
`tensorflow_tensorflow`, `torvalds_linux`. `llvm_llvm-project` không có trong
cleaned nên không nằm trong phạm vi (xem mục 10).

### 2.2 Môi trường chạy

| Thành phần | Giá trị |
|---|---|
| Hệ điều hành | Windows, 16 logical CPU, 16 GB RAM |
| Spark | 4.2.0, Java 22.0.1, Python 3.13 |
| Chế độ | `local[*]` (một máy, không cluster) |
| Driver memory | 6 GB khi build/benchmark |
| Shuffle partitions | 8 (sau tối ưu), 200 (baseline benchmark) |
| AQE | bật ở cấu hình mặc định của pipeline |
| Nén Parquet | zstd |
| Ghi partition | `spark.sql.sources.partitionOverwriteMode=dynamic` |

Toàn bộ benchmark chạy trên cùng một máy, cùng phiên bản dữ liệu, không chạy
song song với job khác. Đây là điều kiện để so sánh tương đối; số tuyệt đối sẽ
khác trên cluster thật.

## 3. Phương pháp

### 3.1 Churn tuyệt đối

Với mỗi `(repo, week_start, file_path)`:

```
C_abs = sum(added_lines + deleted_lines)
```

- Dữ liệu được khử trùng lặp theo khóa logic `(repo, commit_hash, file_path)`
  trước khi cộng, nên replay/merge lại cùng một commit **không** cộng hai lần.
- `added_lines`/`deleted_lines` được cast về `long`; dòng NULL được coi là 0
  (đã được cleaner loại từ trước, validation xác nhận 0 dòng NULL).
- Không lọc bỏ `C_abs = 0`: tuần có tệp nhưng không churn vẫn tồn tại để entropy
  biết `n_files` chính xác.

### 3.2 Churn tương đối

```
C_rel = C_abs / LOC_after
```

- `LOC_after` là `loc_after` của commit **cuối tuần** theo thời gian Git thật:
  sắp xếp `(author_date, commit_hash)` và lấy bản ghi cuối. Không dùng thứ tự
  Kafka hay thứ tự file Parquet.
- `loc_valid = LOC_after IS NOT NULL AND LOC_after >= 0`.
- `C_rel` chỉ được tính khi `loc_valid` **và** `LOC_after > 0`; ngược lại NULL.
  NULL không bị thay bằng 0, không bị xoá dòng.
- `churn_count` = số commit đóng góp vào tệp trong tuần; `n_authors` = số tác giả
  khác nhau; `last_commit_hash` = commit cuối tuần.

### 3.3 Entropy chuẩn hóa

Với mỗi `(repo, week_start)`, chỉ xét các tệp có `C_abs > 0`:

```
p_i = C_abs_i / total_churn
H_raw = -sum(p_i * log2(p_i))
n = số tệp có C_abs > 0
H_norm = H_raw / log2(n)
```

- `n = 0` → `H_norm = NULL` (tuần không có churn dương).
- `n = 1` → `H_norm = 0`.
- `n > 1` → công thức trên; giá trị được kiểm tra nằm trong `[0, 1]`, không
  NaN/Infinity (sai số floating cực nhỏ được kẹp về biên).
- `entropy_contrib = -p_i * log2(p_i)` chỉ gắn cho tệp có `C_abs > 0`; đây là
  thành phần cộng dồn, **không phải** `H_norm`.
- Entropy là hàm DataFrame thuần (`processing/entropy.py`), không phụ thuộc
  `foreachBatch`, watermark hay state streaming; có thể chạy trực tiếp trên
  Parquet và unit-test bằng DataFrame nhỏ.
- Khi bật salting, churn được cộng dồn theo salt trước rồi mới tính entropy;
  không tính entropy từng salt rồi lấy trung bình.

### 3.4 Tổ chức dữ liệu và ghi idempotent

| Bảng | Partition vật lý | Cột chính |
|---|---|---|
| `file_week` | `repo`, `week_start` | `churn_abs`, `churn_rel`, `churn_count`, `n_authors`, `entropy_contrib`, `loc_after_week_end`, `loc_valid`, `last_commit_hash`, `updated_at` |
| `repo_week_entropy` | `repo` | `week_start`, `n_files`, `total_churn`, `entropy_raw`, `entropy_norm`, `updated_at` |

- `file_week` partition theo `(repo, week_start)` đúng yêu cầu; entropy chỉ
  partition theo `repo` để tránh khoảng 9.000 thư mục nhỏ.
- Full run ghi vào `data/metrics/_staging/<run_id>` rồi thay thế nguyên tử thư mục
  đích; scoped run ghi đè động đúng partition `(repo, week_start)`.
- Mỗi partition `(repo, week_start)` được hash về một task ghi, nên mỗi partition
  chỉ sinh một file; `maxRecordsPerFile` và zstd giữ kích thước file hợp lý.
- Tên repo được validate `[A-Za-z0-9._-]+` để không tạo đường dẫn partition sai.

### 3.5 Đo skew và tối ưu

Thứ tự thực hiện:

1. Ghi Parquet partition `(repo, week_start)` — thay đổi bố cục, không đổi số liệu.
2. Đo lại phân phối record theo `repo` và `(repo, week_start)`.
3. Bật AQE (kể cả skew join) và giảm `spark.sql.shuffle.partitions`.
4. Chỉ chạy salting khi cổng quyết định đạt: task chậm nhất / trung vị task > 3,
   record lớn nhất / trung vị record > 10 **và** có spill.

Chỉ số thu thập từ event log JSON của Spark (không phụ thuộc ảnh UI): thời gian
task (min/median/P95/max, max/median), input records/bytes, shuffle read/write,
memory/disk spill, JVM GC, số task và wall-clock. Salting chỉ được đánh giá khi
có đủ ba điều kiện trên; mặc định pipeline chạy `salt_buckets = 0`.

## 4. Chất lượng dữ liệu

### 4.1 Tổng hợp theo repo

| Repo | Input rows | File-week | Churn | `loc=0` | `loc<0` | `C_rel` NULL | Tuần |
|---|---:|---:|---:|---:|---:|---:|---:|
| godotengine_godot | 1.050.919 | 587.294 | 225.847.153 | 72.155 | 0 | 72.155 | 668 |
| kubernetes_kubernetes | 2.053.377 | 1.353.189 | 386.158.711 | 142.265 | 0 | 142.265 | 651 |
| microsoft_vscode | 1.331.409 | 580.100 | 96.224.134 | 96.194 | 0 | 96.194 | 576 |
| mozilla-firefox_firefox | 7.462.844 | 4.459.113 | 503.530.987 | 577.896 | 48 | 577.944 | 1.496 |
| nodejs_node | 3.155.423 | 1.665.269 | 632.356.134 | 171.904 | 0 | 171.904 | 924 |
| postgres_postgres | 465.476 | 286.225 | 44.989.743 | 9.433 | 5 | 9.438 | 1.584 |
| sqlite_sqlite | 152.741 | 49.511 | 5.298.690 | 804 | 0 | 804 | 1.337 |
| tensorflow_tensorflow | 1.272.543 | 775.086 | 124.308.770 | 59.442 | 0 | 59.442 | 577 |
| torvalds_linux | 5.468.630 | 3.901.517 | 1.012.821.236 | 1.262.303 | 0 | 1.262.303 | 1.155 |
| **Tổng** | **22.413.362** | **13.657.304** | **3.031.535.558** | **2.392.396** | **53** | **2.392.449** | **8.968** |

### 4.2 Nhận xét

- Không có dòng trùng lặp sau khử trùng lặp; mọi validation (`null_lines`,
  `negative_lines`, `bad_week_start`, `author_outside_week`, `empty_path`,
  `null_commit`) đều bằng 0 trên cả 9 repo.
- 2.392.396 tệp có `loc_after = 0` (17,52% hàng `file_week`), tập trung ở
  `torvalds_linux` (1,26 triệu) và `mozilla-firefox_firefox` (0,58 triệu). Đây
  thường là tệp bị xoá hoặc rỗng tại thời điểm cuối tuần.
- 53 tệp có `loc_after < 0` (48 ở firefox, 5 ở postgres) được đánh dấu
  `loc_valid = false`, `C_rel = NULL`, vẫn giữ dòng và được đếm trong báo cáo.
  Không có NULL `loc_after` trong dữ liệu sạch.
- Vì `C_rel` NULL gần như trùng khớp `loc <= 0`, mọi thống kê `C_rel` chỉ tính
  trên 11.264.855 hàng có mẫu số dương.

## 5. Entropy chuẩn hóa theo repo

### 5.1 Tổng hợp

| Repo | Tuần | File-week | Min | P50 | P95 | Max | Mean | Tuần `n=1` | Tuần NULL |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| godotengine_godot | 668 | 587.294 | 0,0801 | 0,7223 | 0,8485 | 0,9832 | 0,6889 | 0 | 0 |
| kubernetes_kubernetes | 651 | 1.353.189 | 0,0814 | 0,7233 | 0,8541 | 0,9084 | 0,6795 | 0 | 0 |
| microsoft_vscode | 576 | 580.100 | 0,1501 | 0,7823 | 0,8516 | 0,9695 | 0,7496 | 0 | 0 |
| mozilla-firefox_firefox | 1.496 | 4.459.113 | 0,0648 | 0,7679 | 0,8512 | 0,9847 | 0,7331 | 0 | 0 |
| nodejs_node | 924 | 1.665.269 | 0,0793 | 0,7666 | 0,8518 | 0,9938 | 0,7304 | 0 | 0 |
| postgres_postgres | 1.584 | 286.225 | 0,0000 | 0,7042 | 0,8274 | 0,9280 | 0,6744 | 1 | 0 |
| sqlite_sqlite | 1.337 | 49.511 | 0,1061 | 0,7042 | 0,8239 | 0,9035 | 0,6771 | 0 | 0 |
| tensorflow_tensorflow | 577 | 775.086 | 0,0852 | 0,7979 | 0,8576 | 0,9135 | 0,7602 | 0 | 0 |
| torvalds_linux | 1.155 | 3.901.517 | 0,0000 | 0,7629 | 0,8270 | 0,9181 | 0,7228 | 7 | 0 |
| **Toàn bộ** | **8.968** | **13.657.304** | **0,0000** | **0,7459** | **0,8451** | **0,9938** | **0,7084** | **8** | **0** |

### 5.2 Xu hướng theo năm

`data/reports/entropy_yearly.csv` chứa chuỗi theo `(repo, năm)`; bảng dưới là
trung bình có trọng số theo số tuần trên toàn bộ 9 repo:

| Năm | Tuần | Mean | Median | P95 | Tổng churn |
|---|---:|---:|---:|---:|---:|
| 2015 | 381 | 0,7177 | 0,7384 | 0,8512 | 88.197.408 |
| 2016 | 468 | 0,7111 | 0,7339 | 0,8427 | 129.645.406 |
| 2017 | 468 | 0,7017 | 0,7475 | 0,8433 | 223.516.895 |
| 2018 | 477 | 0,7154 | 0,7543 | 0,8473 | 156.395.744 |
| 2019 | 468 | 0,6784 | 0,7371 | 0,8486 | 218.268.782 |
| 2020 | 468 | 0,7079 | 0,7496 | 0,8471 | 95.382.603 |
| 2021 | 468 | 0,7019 | 0,7430 | 0,8444 | 142.621.288 |
| 2022 | 468 | 0,7155 | 0,7532 | 0,8407 | 139.125.828 |
| 2023 | 468 | 0,7054 | 0,7403 | 0,8365 | 201.298.538 |
| 2024 | 477 | 0,6971 | 0,7363 | 0,8375 | 252.783.774 |
| 2025 | 468 | 0,7056 | 0,7365 | 0,8472 | 657.748.359 |
| 2026* | 414 | 0,7244 | 0,7616 | 0,8468 | 451.121.583 |

\* 2026 chưa hết năm (dữ liệu đến tuần 2026-11-16).

Entropy chuẩn hóa dao động hẹp quanh 0,70–0,72 qua các năm: churn phân bố trên
nhiều tệp chứ không tập trung vào một vài tệp. Các tuần có entropy thấp là tuần
mà một tệp chiếm phần lớn churn (thường là tuần hiếm, repo ít hoạt động), không
phải lỗi dữ liệu. Chuỗi đầy đủ theo tuần nằm ở `data/reports/entropy_series.csv`.

## 6. Phân phối `C_rel`

### 6.1 Tổng hợp

| Repo | Số hàng | Có `C_rel` | NULL | P25 | P50 | P75 | P95 | Max |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| godotengine_godot | 587.294 | 515.139 | 72.155 | 0,0205 | 0,1176 | 1,00 | 2,00 | 1.059,78 |
| kubernetes_kubernetes | 1.353.189 | 1.210.924 | 142.265 | 0,0602 | 1,00 | 1,00 | 2,00 | 10.689,00 |
| microsoft_vscode | 580.100 | 483.906 | 96.194 | 0,0323 | 0,1653 | 1,00 | 2,00 | 17.505,00 |
| mozilla-firefox_firefox | 4.459.113 | 3.881.169 | 577.944 | 0,0248 | 0,1111 | 1,00 | 2,00 | 36.914,33 |
| nodejs_node | 1.665.269 | 1.493.365 | 171.904 | 0,2410 | 1,00 | 1,00 | 3,00 | 26.548,00 |
| postgres_postgres | 286.225 | 276.787 | 9.438 | 0,0076 | 0,0299 | 0,1208 | 1,00 | 1.716,87 |
| sqlite_sqlite | 49.511 | 48.707 | 804 | 0,0048 | 0,0198 | 0,1214 | 1,19 | 3.520,25 |
| tensorflow_tensorflow | 775.086 | 715.644 | 59.442 | 0,0258 | 0,1286 | 1,00 | 2,00 | 2.693,00 |
| torvalds_linux | 3.901.517 | 2.639.214 | 1.262.303 | 0,0073 | 0,0321 | 0,2857 | 1,17 | 10.288,00 |
| **Toàn bộ** | **13.657.304** | **11.264.855** | **2.392.449** | **0,0213** | **0,1285** | **1,00** | **2,00** | **36.914,33** |

### 6.2 Phân bố theo khoảng

| Khoảng `C_rel` | Số hàng | Tỷ lệ |
|---|---:|---:|
| NULL (`loc <= 0`) | 2.392.449 | 17,52% |
| `[0; 0,05)` | 4.195.527 | 30,72% |
| `[0,05; 0,1)` | 1.072.543 | 7,85% |
| `[0,1; 0,25)` | 1.143.550 | 8,37% |
| `[0,25; 0,5)` | 610.404 | 4,47% |
| `[0,5; 1)` | 401.247 | 2,94% |
| `[1; 2)` | 3.138.412 | 22,98% |
| `[2; 5)` | 634.524 | 4,65% |
| `[5; 10)` | 50.919 | 0,37% |
| `>= 10` | 17.729 | 0,13% |

Phân phối lệch phải mạnh và có cụm lớn đúng bằng 1,0 (churn bằng LOC hiện tại,
thường gặp ở tệp nhỏ hoặc tệp mới). Vì đuôi phải rất dài, trung bình (0,797)
không đại diện; báo cáo dùng trung vị 0,1285 và P95 = 2,0. Các giá trị `>= 10`
(0,13%) nên được xem là ngoại lệ cần điều tra riêng nếu dùng cho mô hình.

## 7. Skew và hiệu năng trước/sau

### 7.1 Điều kiện benchmark

- Cửa sổ tuần: **2026-01-05 → 2026-11-16** (46 tuần × 9 repo = **414 partition**
  `(repo, week_start)`).
- Dữ liệu: **2.758.454** dòng cleaned trong cửa sổ; kho cleaned có 8.968 file
  Parquet.
- Máy: Windows 11, 16 logical CPU, 16 GB RAM; Spark 4.2.0, Python 3.13;
  `local[*]`; driver 6 GB.
- Chạy tuần tự, không job khác; baseline và optimized lặp **2 lần**,
  optimized_write 1 lần.
- `baseline`: AQE tắt, `spark.sql.shuffle.partitions=200`, không repartition
  theo `(repo, week_start)`.
- `optimized`: AQE bật (kể cả skew join), `spark.sql.shuffle.partitions=8`,
  repartition theo `(repo, week_start)` trước khi ghi.
- `optimized_write`: như optimized và thực sự ghi Parquet partition
  `(repo, week_start)`.
- Cùng một phiên bản dữ liệu và cùng máy; số tuyệt đối chỉ dùng so sánh tương
  đối, không phải cam kết SLA trên cluster.

### 7.2 Phân phối record đầu vào (skew gốc)

| Phạm vi | Min | Median | P95 | Max | Max/Median |
|---|---:|---:|---:|---:|---:|
| Toàn cửa sổ `(repo, week)` | 34 | 2.797 | 25.224 | 129.875 | **46,4×** |
| godotengine_godot | 676 | 1.587 | 5.332 | 14.285 | 9,0× |
| kubernetes_kubernetes | 812 | 2.329 | 27.812 | 50.397 | 21,6× |
| microsoft_vscode | 2.190 | 6.792 | 21.467 | 22.544 | 3,3× |
| mozilla-firefox_firefox | 6.988 | 12.572 | 21.048 | 37.106 | 3,0× |
| nodejs_node | 969 | 4.672 | 53.967 | 129.875 | 27,8× |
| postgres_postgres | 96 | 504 | 969 | 3.721 | 7,4× |
| sqlite_sqlite | 34 | 160 | 497 | 556 | 3,5× |
| tensorflow_tensorflow | 540 | 2.058 | 24.173 | 52.644 | 25,6× |
| torvalds_linux | 98 | 3.674 | 6.005 | 17.774 | 4,8× |

Skew dữ liệu là thật: tỉ lệ max/median toàn cục **46,4×**, cao nhất ở
`nodejs_node` (27,8×), `tensorflow_tensorflow` (25,6×) và
`kubernetes_kubernetes` (21,6×). Đây là lý do phải đo trước khi quyết định
salting, thay vì bật mặc định.

### 7.3 Hiệu năng trước/sau

| Variant | Runs | Wall (s) | Tasks | Task P95 (ms) | Task max (ms) | Task max/median | Input max | Input max/median | Shuffle read | Shuffle write | Spill | GC |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `baseline` | 2 | 315,9 | 12.730 | 2.441 | 3.438 | 23,7× | 273.330 | 36,3× | 347,5 MB | 347,5 MB | 0 | 25,9 s |
| `optimized` | 2 | **46,7** | 9.228 | 0 | **550,5** | **6,0×** | 273.330 | 36,3× | **198,5 MB** | **198,5 MB** | 0 | **7,7 s** |
| `optimized_write` | 1 | 138,5 | 10.686 | 589 | 2.884 | 13,2× | 273.330 | 36,3× | 1,83 GB | 1,64 GB | 0 | 32,5 s |

- Wall-clock giảm **315,9 → 46,7 s** (nhanh **6,76×**); task chậm nhất giảm
  **3.438 → 550,5 ms** (6,2×); tỉ lệ task max/median giảm **23,7× → 6,0×**.
- Shuffle read/write giảm **347,5 → 198,5 MB** (43%); JVM GC giảm
  **25,9 → 7,7 s** (3,4×); không có memory/disk spill ở cả hai.
- `optimized_write` mất 138,5 s vì cộng thêm ghi 414 partition, vẫn thấp hơn
  baseline không ghi (315,9 s). Shuffle tăng do bước repartition/ghi, nhưng
  không spill.
- `Task P50 = 0 ms` ở cả baseline và optimized vì phần lớn task rất nhỏ; vì vậy
  bảng dùng P95/max và `max/median` trên các task > 0 ms.
- `Input max/median` giữ nguyên **36,3×**: tối ưu không làm thay đổi phân phối
  dữ liệu, chỉ giảm chi phí xử lý các khóa lớn.

### 7.4 Skew task/input trước–sau

| Variant | Metric | Min | Median | P95 | Max | Max/Median (bỏ 0) |
|---|---|---:|---:|---:|---:|---:|
| `input` | `rows_per_repo_week` | 34 | 2.797 | 25.224 | 129.875 | 46,4× |
| `baseline` | `task_duration_ms` | 0 | 0 | 2.441 | 3.438 | 23,7× |
| `baseline` | `input_records` | 0 | 0 | 0 | 273.330 | 36,3× |
| `baseline` | `input_bytes` | 0 | 0 | 0 | 22.374 | 2,03× |
| `optimized` | `task_duration_ms` | 0 | 0 | 0 | 550,5 | 6,0× |
| `optimized` | `input_records` | 0 | 0 | 0 | 273.330 | 36,3× |
| `optimized` | `input_bytes` | 0 | 0 | 0 | 22.374 | 2,03× |
| `optimized_write` | `task_duration_ms` | 0 | 0 | 589 | 2.884 | 13,2× |
| `optimized_write` | `input_records` | 0 | 0 | 2.265,75 | 273.330 | 36,3× |
| `optimized_write` | `input_bytes` | 0 | 0 | 10.278,5 | 22.374 | 2,03× |

`input_records` và `input_bytes` có P95 = 0 vì phần lớn task không đọc dữ liệu
(task mô tả schema/partition); `max/median` được tính trên các task có giá trị
> 0. Đây là metric input của task Spark, không phải dung lượng Parquet đầu vào.

### 7.5 Bố cục Parquet và số file

Kết quả ghi toàn cửa sổ 2026 (414 partition):

| Chỉ số | Giá trị |
|---|---:|
| File `file_week` | 414 |
| Partition `(repo, week_start)` | 414 |
| Số hàng | 1.567.047 |
| Dung lượng | 36,0 MB |
| Rows/partition P50 | 1.283,5 |
| Rows/partition P95 | 23.286,5 |
| Rows/partition max | 47.688 |
| File size P50 | 40,0 KB |
| File size P95 | 371,6 KB |
| File size max | 744,7 KB |
| File entropy | 9 file, 27,9 KB |

Mỗi partition `(repo, week_start)` tạo đúng **một file**, nên 414 partition
sinh 414 file thay vì hàng nghìn file nhỏ. Để so sánh trực tiếp với cách ghi cũ,
đã chạy thêm cùng một phạm vi nhỏ (46 tuần × `sqlite_sqlite` = 46 partition)
cho cả hai cách ghi; dữ liệu do `processing/benchmark_layout.py` sinh ra và lưu
ở `data/reports/write_layout_scoped.json`:

| Variant | File | Partition | Dung lượng | File P50 | File P95 | Wall (s) | Tasks |
|---|---:|---:|---:|---:|---:|---:|---:|
| `baseline_write` | 2.167 | 46 | 7,31 MB | 3,36 KB | 3,50 KB | 119,7 | 5.019 |
| `optimized_write` | **46** | 46 | **268 KB** | 5,30 KB | 8,47 KB | **13,2** | **1.469** |

Hai cách ghi cho **cùng 2.584 hàng**, cùng phân phối rows/partition (P50 43,5;
P95 124,75; max 156), tức số liệu không đổi. Cách tối ưu tạo **ít hơn 47,1×**
số file, nhanh hơn **9,0×** và nhỏ hơn **27,3×** dung lượng (do loại bỏ hàng
nghìn file vài KB). Ngoại suy tuyến tính cho 414 partition:
2.167 / 46 × 414 ≈ **19.500 file**, khớp với quan sát **hơn 18.076 file** khi
baseline_write toàn cửa sổ bị dừng sau 12 phút. Vì vậy bảng so sánh dùng phạm vi
nhỏ cùng 46 tuần thay cho baseline_write toàn cửa sổ chưa hoàn tất.

Output đầy đủ 9 repo (mọi tuần) có 8.968 file cho 8.968 partition, dung lượng
360,1 MB; file P50 20,6 KB, P95 121,3 KB, max 2,05 MB. File nhỏ là hệ quả trực
tiếp của yêu cầu partition theo tuần; partition pruning và zstd giữ chi phí đọc
chấp nhận được, và có thể compact theo `(repo, năm)` sau này mà không đổi schema.

### 7.6 Cổng quyết định salting

- Stage quan trọng: id **50** (`$anonfun$withThreadLocalCaptured$1`).
- Task duration max/median (bỏ task 0 ms): **3,54×** (optimized run 0); input
  record max/median: **21,48×**; spill: **0 byte**.
- Cổng yêu cầu đồng thời: duration > 3, records > 10 **và** spill > 0 →
  **KHÔNG ĐẠT** vì không có spill.
- Hai lần optimized có duration max/median lần lượt 4,27× và 7,71×; input
  max/median 36,3×; cả hai đều không spill. Đây là bằng chứng rằng skew dữ liệu
  tồn tại nhưng chưa gây tràn bộ nhớ hay nghẽn task ở cấu hình hiện tại.

## 8. Quyết định salting

**Không bật salting.** `salt_buckets = 0` là mặc định của pipeline.

Lý do:

1. **Cổng định lượng không đạt.** Spill = 0 ở cả baseline, optimized và
   optimized_write. Mặc dù tỉ lệ duration và records vượt ngưỡng, không có spill
   để chứng minh salting sẽ cải thiện hiệu năng.
2. **Tối ưu bố cục + AQE đã đủ.** Wall-clock giảm 6,76×, task max giảm 6,2×,
   shuffle giảm 43%, GC giảm 3,4×. Salting thêm một shuffle và nhân bản bản ghi
   theo số salt, có nguy cơ tăng chi phí mà không có lợi ích đo được.
3. **Không phải nút thắt.** Task chậm nhất sau tối ưu chỉ 550,5 ms; dữ liệu skew
   thật (max/median 46,4×) nhưng AQE đã xử lý được, không có spill.
4. **Giữ khả năng bật khi có bằng chứng.** Nếu lần chạy sau có spill > 0 và cả
   hai tỉ lệ vượt ngưỡng, có thể chạy lại với `--salt-buckets 4`. Khi đó churn
   được cộng dồn theo salt trước rồi mới tính entropy, **không** lấy trung bình
   entropy của từng salt. Test `test_entropy.py` xác nhận kết quả salted và
   không salted giống nhau.
5. **Không thay đổi số liệu.** Salting chỉ thay đổi cách chia task; rows, churn,
   `C_rel` và entropy phải giữ nguyên. Vì vậy nó chỉ được bật khi có lợi ích
   hiệu năng rõ ràng, không phải để "cho đều" theo cảm tính.

## 9. Kiểm chứng

### 9.1 Unit test

- `tests/processing/test_metrics.py`: churn, khử trùng lặp, thứ tự commit cuối
  tuần, `loc_valid`/`C_rel` NULL, validation.
- `tests/processing/test_entropy.py`: `n=0`, `n=1`, nhiều tệp, tổng
  `entropy_contrib`, so sánh kết quả salted và không salted.
- `tests/processing/test_build_metrics.py`: build đầy đủ idempotent và scoped
  week chỉ ghi đè đúng partition.
- `tests/processing/test_benchmark_skew.py`: percentile, `max/median` (bỏ task
  0 ms), parse event log, cổng salting.
- `tests/processing/test_report_data.py`: biên phân khoảng `C_rel`, đếm tuần
  NULL/`n=1`, tách NULL khỏi 0, xuất bảng hiệu năng/skew/bố cục từ
  `benchmark.json`.

Tổng cộng **31 test** (30 unit + 1 integration) đạt; integration test so khớp
metrics Spark với pandas/pyarrow trên `sqlite_sqlite`.

### 9.2 Kiểm chứng độc lập

`processing/verify_metrics.py` đọc cleaned Parquet và metrics Parquet, tính lại
toàn bộ churn/entropy bằng pandas/pyarrow (không dùng Spark), rồi so từng khóa.
Kết quả trên `sqlite_sqlite` (49.511 hàng `file_week`, 1.337 tuần):
**0 mismatch** ở cả hai bảng; sai lệch tuyệt đối lớn nhất `1,1e-16` cho
`entropy_contrib` và `5,6e-16` cho `entropy_norm` (chỉ là sai số floating;
`churn_abs`, `churn_rel`, `loc_after_week_end`, `last_commit_hash` khớp tuyệt đối).
Kết quả được lưu ở `data/metrics/_meta/verify_sqlite_sqlite.json`.

### 9.3 Tính idempotent

Test `test_build_metrics.py` chạy full build hai lần trên cùng dữ liệu nhỏ và
xác nhận cùng số hàng, cùng churn, cùng entropy. Scoped run theo tuần chỉ thay
partition tương ứng của `file_week` và thay toàn bộ `repo=<tên>` của entropy
(entropy luôn tính lại trên toàn lịch sử repo để không ghép sai).

## 10. Hạn chế và lưu ý

1. **Thiếu LLVM.** `llvm_llvm-project` không có trong `data/cleaned` (lỗi thiếu
   đĩa khi tính LOC ở lần cào trước), nên báo cáo chỉ phủ 9/10 repo. Không thể
   suy ra entropy của LLVM từ dữ liệu hiện có.
2. **`loc_after <= 0`.** 17,52% hàng có `C_rel = NULL`. Đây là lựa chọn có chủ
   đích: giữ dòng, không chia cho 0, không gán 0. Các phân tích dùng `C_rel` cần
   loại NULL thay vì coi là 0.
3. **Tuần một tệp.** 8 tuần có `n_files = 1` → `entropy_norm = 0` theo quy ước,
   không phải NULL. Vì vậy min entropy toàn cục bằng 0 dù không có tuần lỗi.
4. **File nhỏ.** Partition `(repo, week_start)` tạo đúng một file mỗi partition:
   **8.968 file** cho `file_week` toàn bộ 9 repo (360,1 MB; file P50 20,6 KB,
   P95 121,3 KB, max 2,05 MB). Đây là hệ quả trực tiếp của yêu cầu partition;
   zstd và partition pruning giữ chi phí đọc chấp nhận được. Nếu số file thành
   vấn đề, có thể compact theo `(repo, năm)` trong một job bảo trì riêng mà
   không đổi schema.
5. **Chế độ local.** Benchmark chạy `local[*]` trên một máy 16 GB, không phải
   cluster. Số liệu dùng để so sánh trước/sau, không dùng để cam kết SLA.
6. **Không có Kafka/streaming trong repo.** Entropy được hiện thực thuần batch,
   đúng yêu cầu độc lập với `foreachBatch`/watermark. Không thay đổi kiến trúc
   Kafka – Spark – Parquet – API.
7. **`updated_at`.** Dùng `current_timestamp()` của lần chạy, nên không
   deterministic giữa các lần build; không dùng làm khóa.
8. **Khử trùng lặp.** Với khóa trùng hoàn toàn, `dropDuplicates` giữ một dòng
   tùy ý. Churn không đổi vì `added/deleted` giống nhau; nếu `loc_after` khác
   nhau giữa các bản replay, giá trị được giữ có thể khác. Dữ liệu hiện tại
   không có trường hợp này (0 dòng trùng).

9. **Baseline_write toàn cửa sổ chưa hoàn tất.** Khi chạy baseline_write cho
   414 partition, job đã tạo hơn 18.076 file sau 12 phút nên được dừng để tránh
   làm đầy đĩa; do đó bảng so sánh bố cục ở mục 7.5 dùng phạm vi nhỏ 46
   partition (cùng 46 tuần, một repo) với cả hai cách ghi. Ngoại suy tuyến tính
   cho 414 partition là khoảng 19.500 file, phù hợp với quan sát thực tế.

## 11. Cách tái lập

```powershell
# 1. Build metrics cho toàn bộ repo
processing\.venv\Scripts\python.exe -m processing.build_metrics `
  --driver-memory 6g --shuffle-partitions 8

# 2. Kiểm chứng độc lập trên một repo nhỏ
processing\.venv\Scripts\python.exe -m processing.verify_metrics `
  --repo sqlite_sqlite

# 3. Benchmark skew (baseline vs optimized, đo cả ghi Parquet)
processing\.venv\Scripts\python.exe -m processing.benchmark_skew `
  --start-week 2026-01-05 --end-week 2026-11-16 `
  --repeats 2 --measure-write --driver-memory 6g

# 4. So sánh bố cục ghi trên phạm vi nhỏ (baseline vs optimized)
processing\.venv\Scripts\python.exe -m processing.benchmark_layout `
  --repo sqlite_sqlite --start-week 2026-01-05 --end-week 2026-11-16

# 5. Xuất báo cáo CSV/JSON
processing\.venv\Scripts\python.exe -m processing.report_data `
  --driver-memory 4g --shuffle-partitions 8
```

## 12. Tệp dữ liệu

| Tệp | Nội dung |
|---|---|
| `data/metrics/file_week/` | Parquet partition `(repo, week_start)` |
| `data/metrics/repo_week_entropy/` | Parquet partition `repo` |
| `data/metrics/_meta/run.json` | Metadata lần build đầy đủ |
| `data/metrics/_benchmark/_meta/benchmark.json` | Kết quả benchmark thô (event log, từng run) |
| `data/metrics/_meta/verify_sqlite_sqlite.json` | Kết quả kiểm chứng độc lập |
| `data/reports/entropy_series.csv` | Chuỗi entropy theo `(repo, tuần)` |
| `data/reports/entropy_yearly.csv` | Entropy theo `(repo, năm)` |
| `data/reports/entropy_summary.csv` | Tổng hợp entropy theo repo |
| `data/reports/churn_rel_summary.csv` | Tổng hợp `C_rel` theo repo |
| `data/reports/churn_rel_distribution.csv` | Phân bố `C_rel` theo khoảng |
| `data/reports/repo_summary.csv` | Tổng hợp input/output/chất lượng theo repo |
| `data/reports/metrics_summary.json` | Bản sao metadata build |
| `data/reports/performance_before_after.csv` | Hiệu năng baseline/optimized/optimized_write |
| `data/reports/skew_before_after.csv` | Skew task/input trước–sau |
| `data/reports/write_layout_before_after.csv` | Số file/kích thước partition của optimized_write toàn cửa sổ |
| `data/reports/file_week_layout.json` | Thống kê file/partition của output đầy đủ |
| `data/reports/write_layout_scoped.json` | So sánh bố cục ghi baseline/optimized trên phạm vi nhỏ |
| `data/reports/benchmark_summary.json` | Điều kiện benchmark và kết luận salting |

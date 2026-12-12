# Contract — Metrics

## 1. Mục đích

Định nghĩa grain, công thức, NULL semantics và phạm vi tính lại cho:

- `file_week_metrics`
- `repo_week_entropy`
- Các giá trị dùng làm baseline/feature.

Contract này **không** chốt các GAP đang mở; chỗ nào chưa chốt được ghi rõ.

## 2. Grain

### 2.1. `file_week`

Một hàng cho mỗi `(repo_id, week_start, file_path)`.

| Cột | Kiểu | Nullable | Ghi chú |
|---|---|---|---|
| `repo` | String | Không | `repo_id` |
| `week_start` | Date | Không | Thứ Hai, UTC |
| `file_path` | String | Không | Path đích |
| `churn_abs` | Int64 | Không | Tổng `added+deleted` |
| `churn_rel` | Double | Có | `churn_abs / loc_after_week_end` nếu hợp lệ |
| `delete_ratio` | Double | Có | `sum(deleted_lines)/churn_abs`; NULL khi `churn_abs=0` (DEC-22) |
| `churn_count` | Int64 | Không | Đơn vị chưa chốt (GAP-12) |
| `n_authors` | Int64 | Không | Distinct `author_email` |
| `loc_after_week_end` | Int64 | Có | LOC sau commit cuối tuần |
| `loc_valid` | Boolean | Không | `loc_after_week_end IS NOT NULL AND >= 0` |
| `last_commit_hash` | String | Có | Commit cuối tuần |
| `entropy_contrib` | Double | Có | `-p*log2(p)` |
| `updated_at` | Timestamp | Không | Version |

### 2.2. `repo_week_entropy`

Một hàng cho mỗi `(repo_id, week_start)`.

| Cột | Kiểu | Nullable | Ghi chú |
|---|---|---|---|
| `repo` | String | Không | |
| `week_start` | Date | Không | |
| `n_files` | Int64 | Không | Số file có `churn_abs > 0` |
| `total_churn` | Int64/Double | Không | Tổng churn dương |
| `entropy_raw` | Double | Có | `-sum(p log2 p)` |
| `entropy_norm` | Double | Có | `[0,1]` |
| `updated_at` | Timestamp | Không | |

## 3. Công thức

### 3.1. Churn tuyệt đối

```text
churn_abs(f,w) = sum_{c in C(f,w)} (added_lines_c + deleted_lines_c)
```

- Chỉ sau khi dedupe `(repo_id, commit_hash, file_path)`.
- Binary NULL bị loại trước khi đến metrics.
- Không lọc `churn_abs = 0` khỏi `file_week`.

### 3.2. Churn tương đối

```text
churn_rel(f,w) = churn_abs(f,w) / loc_after_week_end(f,w)
                 nếu loc_valid AND loc_after_week_end > 0
               = NULL
                 nếu loc_after_week_end = 0, NULL, hoặc < 0
```

- **DEC-18 (CONFIRMED):** giữ `NULL` khi `loc_after_week_end` NULL, âm hoặc bằng 0;
  không thay bằng 0.

### 3.3. `delete_ratio`

```text
delete_ratio(f,w) = sum_{c in C(f,w)} deleted_lines_c / churn_abs(f,w)
                  = NULL  nếu churn_abs(f,w) = 0 hoặc không xác định
```

- **DEC-22 (CONFIRMED):** mẫu số là `churn_abs = sum(added_lines + deleted_lines)` trên
  cùng grain file-week sau dedupe; giá trị thuộc `[0,1]`.
- Không thay NULL bằng 0. Không thêm cột tổng `deleted_lines` vào `file_week_metrics`;
  tổng này chỉ dùng trong bước transform.
- Loader/schema cho phép NULL.

### 3.4. `churn_count`

- **DEC-18 (CONFIRMED):** `churn_count` = số commit duy nhất chạm file trong tuần sau khi
  dedupe `(repo, commit_hash, file_path)` (tương đương `count(rows)` sau dedupe);
  không đếm số sự kiện Kafka.

### 3.5. `n_authors`

```text
n_authors(f,w) = count(distinct author_email)
```

- Không dùng `author_name`.

### 3.6. Entropy

```text
p_i = churn_abs_i / total_churn
H_raw = -sum_i p_i * log2(p_i)
n = n_files
entropy_norm = NULL   nếu n = 0
             = 0      nếu n = 1
             = H_raw / log2(n) nếu n > 1
```

- Chỉ xét file có `churn_abs > 0`.
- `n_files` = số file dương.
- `total_churn` = tổng churn dương; phải nhất quán `file_week`.
- `entropy_contrib_i = -p_i * log2(p_i)`; NULL nếu không đóng góp/không xác định.
- **DEC-18 (CONFIRMED):** tuần không churn giữ `n_files=0`, `entropy_raw=NULL`,
  `entropy_norm=NULL`; không thay NULL bằng 0.

### 3.7. Tuần và thời gian

- `week_start` = thứ Hai UTC.
- `committed_at` quyết định tuần.
- `loc_after_week_end` lấy theo `(committed_at, commit_hash)` — không theo thứ tự Kafka/file.

## 4. Dedupe và validation

- Dedupe theo `(repo_id, commit_hash, file_path)` trước khi cộng.
- Validate:
  - `week_start` thứ Hai.
  - `committed_at` trong `[week_start, week_start+7)`.
  - `added/deleted` NULL hoặc >= 0; không lệch.
  - `file_path` không rỗng.
  - Không trùng khóa `file_week`.
- Nếu vi phạm: fail rõ ràng hoặc ghi quality report; không tự sửa.

## 5. Phạm vi tính lại (FR-10)

- Khi có commit mới, chỉ tính lại các `(repo_id, week_start, file_path)` bị ảnh hưởng.
- `repo_week_entropy` tính lại các `(repo_id, week_start)` bị ảnh hưởng.
- Không bắt buộc tính lại toàn bộ lịch sử repo cho entropy; mỗi tuần độc lập.
- Với batch Parquet hiện tại, `processing/build_metrics.py` có full/scoped; xem `processing/README.md` §6.3.
- Scoped run phải thay đúng scope, không để sót dữ liệu cũ.
- **DEC-23 (CONFIRMED):** MET-01 không dùng watermark và không đánh dấu tuần đã đóng;
  late event/correction được xử lý bằng recompute scope `(repo, week_start)` với
  `replace_scope`. Mỗi tuần entropy độc lập.

## 6. Baseline

- Baseline xếp hạng = `churn_abs` giảm dần.
- Dùng để so sánh risk model ở Stage 3.
- Không dùng baseline để thay risk score.

## 7. Mapping sang ClickHouse

Xem `clickhouse-schema-contract.md`:

- `file_week` → `file_week_metrics`, bỏ các cột nội bộ không có trong DDL.
- `repo_week_entropy` → `repo_week_entropy`.
- `delete_ratio`/`churn_rel` nullable.

## 8. Trạng thái edge case

| Case | Trạng thái | Hành vi hiện tại | Ghi chú |
|---|---|---|---|
| `loc_after = 0` | CONFIRMED | `churn_rel = NULL` | DEC-18 |
| `loc_after < 0` | CONFIRMED | `loc_valid=false`, `churn_rel=NULL` | Giữ dữ liệu, cảnh báo |
| `total_churn = 0` | CONFIRMED | `entropy_norm=NULL` | DEC-18 |
| `n_files = 0` | CONFIRMED | `entropy_norm=NULL` | DEC-18 |
| `n_files = 1` | CONFIRMED | `entropy_norm=0` | FR-08 |
| `churn_abs = 0` | CONFIRMED | Giữ hàng; không vào entropy | Không lọc |
| `delete_ratio` | CONFIRMED | `sum(deleted)/churn_abs`; NULL khi `churn_abs=0` | DEC-22 |
| `churn_count` | CONFIRMED | Số commit duy nhất sau dedupe | DEC-18 |

## 9. Không thuộc contract

- Risk features/label (xem `model-contract.md`).
- Cách ghi ClickHouse (xem `clickhouse-sink-contract.md`).
- Cách hiển thị dashboard.

## 10. Acceptance gợi ý cho MET-01

- Công thức đã chốt cho `churn_abs`, `churn_rel` (NULL), `n_authors`, entropy `n=0/1/>1`.
- Dedupe đúng.
- NULL không bị thay bằng 0.
- Scoped recompute đúng.
- GAP-10..13 đã chốt (DEC-18, DEC-22) và được ghi rõ.
- Có test cho tuần `n=0`, `n=1`, `n>1`, `loc=0`.
- `delete_ratio` đúng DEC-22; NULL khi `churn_abs=0` (không ghi 0).
- Scoped recompute không dùng watermark (DEC-23).

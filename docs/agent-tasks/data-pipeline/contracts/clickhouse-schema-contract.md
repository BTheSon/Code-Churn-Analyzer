# Contract — ClickHouse Schema

## 1. Mục đích

Định nghĩa lược đồ ClickHouse canonical cho PTTK, làm nguồn cho:

- `CH-01` (DDL + sink library).
- `STR-01`, `MET-01`, `ML-04` (direct writer).
- `SYNC-01` (Parquet loader).
- API (đọc; ngoài phạm vi Task Pack).

DDL hiện tại: `storage/clickhouse/init.sql`. Contract này mô tả **trạng thái đích**; CH-01 cập nhật DDL tương ứng.

## 2. Nguyên tắc

- 5 bảng phân tích: `file_changes`, `file_week_metrics`, `file_week_risk`, `repo_week_entropy`, `daily_activity`.
- Bảng nội bộ (`_sync_ledger`, `*_staging`) không tính vào 5 bảng phân tích.
- `ReplacingMergeTree(updated_at)` chỉ chọn phiên bản mới khi merge nền; đọc cần `FINAL`/`argMax`.
- `updated_at` là `DateTime64(3, 'UTC')`.
- Thời gian lưu UTC; tuần bắt đầu thứ Hai.
- Tỷ lệ/điểm dùng Float; không mặc định là phần trăm.
- NULL khác 0; không thay NULL bằng 0 nếu chưa chốt.

## 3. `file_changes`

```sql
CREATE TABLE IF NOT EXISTS file_changes
(
    repo            String,
    commit_hash     String,
    file_path       String,
    committed_at    DateTime('UTC'),
    author_name     String,
    author_email    String,
    added_lines     UInt64,
    deleted_lines   UInt64,
    loc_after       Nullable(Int64),
    is_bugfix       Nullable(Bool),
    churn_type      String DEFAULT '',
    schema_version  UInt32,
    updated_at      DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(committed_at)
ORDER BY (repo, commit_hash, file_path);
```

| Cột | Ghi chú |
|---|---|
| `repo` | `repo_id = owner_name` (DEC-05) |
| `committed_at` | Author date UTC (DEC-06) |
| `added_lines`/`deleted_lines` | Non-null sau cleaning; binary bị loại |
| `loc_after` | Nullable/Int64; có thể âm |
| `is_bugfix` | Nullable; NULL = chưa phân loại |
| `churn_type` | Mặc định rỗng |
| `updated_at` | Version cho ReplacingMergeTree |

Khóa logic: `(repo, commit_hash, file_path)`.

## 4. `file_week_metrics`

```sql
CREATE TABLE IF NOT EXISTS file_week_metrics
(
    repo             String,
    week_start       Date,
    file_path        String,
    churn_abs        Float64,
    churn_rel        Nullable(Float64),
    delete_ratio     Nullable(Float64),
    churn_count      UInt32,
    n_authors        UInt32,
    entropy_contrib  Nullable(Float64),
    updated_at       DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(week_start)
ORDER BY (repo, week_start, file_path);
```

- `delete_ratio` nullable theo DEC-22 (NULL khi `churn_abs=0`) và để tương thích
  Parquet legacy thiếu cột; loader ghi NULL nếu thiếu.
- `churn_rel` nullable vì GAP-11.
- `entropy_contrib` nullable khi không đóng góp/không xác định.
- `churn_count`/`n_authors` non-null.

## 5. `file_week_risk`

```sql
CREATE TABLE IF NOT EXISTS file_week_risk
(
    repo           String,
    week_start     Date,
    file_path      String,
    risk_score     Float64,
    model_version  String,
    updated_at     DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(week_start)
ORDER BY (repo, week_start, file_path);
```

- `risk_score` 0–1; không mặc định là xác suất đã hiệu chuẩn.
- `model_version` do training sinh theo **DEC-19** (`<model_type>-<YYYYMMDD>-<NNN>`).

## 6. `repo_week_entropy`

```sql
CREATE TABLE IF NOT EXISTS repo_week_entropy
(
    repo          String,
    week_start    Date,
    n_files       UInt32,
    total_churn   Float64,
    entropy_raw   Nullable(Float64),
    entropy_norm  Nullable(Float64),
    updated_at    DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(week_start)
ORDER BY (repo, week_start);
```

- `entropy_raw` thêm để khớp output processing; có thể NULL.
- `entropy_norm` nullable khi `n_files = 0` (GAP-13).
- `total_churn` = tổng churn các file tham gia entropy; phải nhất quán `file_week_metrics`.

## 7. `daily_activity`

```sql
CREATE TABLE IF NOT EXISTS daily_activity
(
    repo         String,
    day          Date,
    author_email String,
    author_name  SimpleAggregateFunction(max, String),
    commits      AggregateFunction(uniqExact, String),
    added        SimpleAggregateFunction(sum, UInt64),
    deleted      SimpleAggregateFunction(sum, UInt64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(day)
ORDER BY (repo, day, author_email);
```

- Khóa logic `(repo, day, author_email)`.
- `commits` đọc bằng `uniqExactMerge(commits)`.
- `added`/`deleted` đọc bằng `sum(added)`/`sum(deleted)`.
- `author_name` chọn `max`; email là định danh.
- DB-04 (GAP-23): **DEC-20** giữ baseline `AggregateFunction(uniqExact, String)`,
  đọc bằng `uniqExactMerge(commits)`; không đổi trong phạm vi Task Pack.

## 8. Materialized View

```sql
CREATE MATERIALIZED VIEW IF NOT EXISTS daily_activity_mv
TO daily_activity
AS
SELECT
    repo,
    toDate(committed_at) AS day,
    author_email,
    max(author_name) AS author_name,
    uniqExactState(commit_hash) AS commits,
    sum(added_lines) AS added,
    sum(deleted_lines) AS deleted
FROM file_changes
GROUP BY repo, day, author_email;
```

- MV chạy khi INSERT vào `file_changes`.
- MV không deduplicate; `sum` cộng lặp nếu insert lặp.
- Append path: sink anti-join trước khi insert.
- Replace path: sink rebuild `daily_activity` theo tháng (DEC-13).
- Không dựa vào MV cho replay/backfill.

## 9. Bảng nội bộ

### 9.1. `_sync_ledger`

```sql
CREATE TABLE IF NOT EXISTS _sync_ledger
(
    batch_id       String,
    source         LowCardinality(String),
    target_table   String,
    mode           LowCardinality(String),
    scope_hash     String,
    status         LowCardinality(String),
    rows_in        UInt64,
    rows_written   UInt64,
    checksum       String,
    source_version DateTime64(3, 'UTC'),
    error          String,
    started_at     DateTime64(3, 'UTC'),
    finished_at    Nullable(DateTime64(3, 'UTC')),
    updated_at     DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (batch_id, target_table);
```

`status`: `received`, `staging`, `committed`, `failed`.

### 9.2. Bảng staging

Tạo bằng `CREATE TABLE ... AS <target>` nhưng không gắn MV:

- `file_changes_staging`
- `file_week_metrics_staging`
- `file_week_risk_staging`
- `repo_week_entropy_staging`
- `daily_activity_staging`

Staging được truncate trước mỗi batch.

## 10. Đọc dữ liệu

- `file_changes`: `SELECT ... FROM file_changes FINAL` hoặc `argMax` theo `updated_at`.
- `file_week_metrics`, `file_week_risk`, `repo_week_entropy`: tương tự.
- `daily_activity`: `uniqExactMerge(commits)`, `sum(added)`, `sum(deleted)`.
- API ngoài phạm vi Task Pack nhưng phải biết nullable/aggregate.

## 11. Thay đổi so với DDL hiện tại

| Thay đổi | Lý do |
|---|---|
| `added_lines/deleted_lines` UInt32 → UInt64 | Tránh tràn file lớn; khớp parser |
| `loc_after` UInt32 → Nullable(Int64) | Giữ NULL/âm |
| `is_bugfix` Bool → Nullable(Bool) | Label có thể chưa có |
| `churn_rel`, `delete_ratio`, `entropy_norm` → Nullable | Không thay NULL bằng 0 |
| Thêm `entropy_raw` | Khớp output processing |
| Thêm partition tháng cho bảng tuần/ngày | `REPLACE PARTITION` |
| Thêm `_sync_ledger`, `*_staging` | Idempotency |
| `daily_activity` partition theo tháng | Rebuild/replace |

Đây là thay đổi schema; CH-01 phải cập nhật `init.sql`, ghi migration/recreate trong Handoff, và không tự chạy migration trên dữ liệu chia sẻ.

## 12. Không thuộc contract

- Công thức `delete_ratio`, `churn_rel`, `churn_count`, entropy edge case.
- Cách tính `risk_score`.
- Nơi lưu model artifact.
- API response schema.

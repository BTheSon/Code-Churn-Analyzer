-- ============================================================================
-- Code Churn Analyzer - ClickHouse canonical schema
-- Năm bảng phân tích + ledger nội bộ. Mọi thời gian lưu UTC.
-- Tuần bắt đầu thứ Hai (toMonday). Nguồn: contracts/clickhouse-schema-contract.md.
--
-- Bảng staging (*_staging) không khai báo ở đây; storage.clickhouse.sink tạo
-- bằng "CREATE TABLE ... AS <target>" để bảo đảm cùng cấu trúc/partition.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. file_changes
-- Dữ liệu cấp tệp/commit. Khóa logic: (repo, commit_hash, file_path).
-- ----------------------------------------------------------------------------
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

-- ----------------------------------------------------------------------------
-- 2. file_week_metrics
-- Churn/hoạt động/đóng góp entropy theo tệp/repo/tuần.
-- Khóa logic: (repo, week_start, file_path).
-- ----------------------------------------------------------------------------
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

-- ----------------------------------------------------------------------------
-- 3. file_week_risk
-- Điểm rủi ro do job MLlib sinh. Khóa logic: (repo, week_start, file_path).
-- ----------------------------------------------------------------------------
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

-- ----------------------------------------------------------------------------
-- 4. repo_week_entropy
-- Entropy chuẩn hóa theo repo/tuần. Khóa logic: (repo, week_start).
-- ----------------------------------------------------------------------------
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

-- ----------------------------------------------------------------------------
-- 5. daily_activity
-- Tổng hợp hoạt động theo repo/ngày/tác giả.
-- Khóa logic: (repo, day, author_email).
-- Aggregate state (DEC-20):
--   commits -> uniqExact trên commit_hash, đọc bằng uniqExactMerge
--   added/deleted -> sum state
--   author_name -> max, chỉ để hiển thị; email là định danh
-- ----------------------------------------------------------------------------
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

-- MV chỉ dành cho đường append. Không deduplicate: sink phải anti-join trước
-- khi INSERT, còn đường replace phải rebuild daily_activity theo tháng.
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

-- ----------------------------------------------------------------------------
-- 6. _sync_ledger (nội bộ)
-- Điều phối idempotency/retry theo batch_id + target_table.
-- status: received | staging | committed | failed
-- ----------------------------------------------------------------------------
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

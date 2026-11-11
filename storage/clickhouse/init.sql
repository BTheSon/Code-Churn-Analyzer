-- ============================================================================
-- Code Churn Analyzer - ClickHouse canonical schema
-- Five analysis tables only. All timestamps are stored in UTC.
-- Week boundaries use toMonday(committed_at).
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. file_changes
-- Source table at file/commit granularity.
-- Logical key: (repo, commit_hash, file_path)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS file_changes
(
    repo            String,
    commit_hash     String,
    file_path       String,
    committed_at    DateTime('UTC'),
    author_name     String,
    author_email    String,
    added_lines     UInt32,
    deleted_lines   UInt32,
    loc_after       UInt32,
    is_bugfix       Bool,
    churn_type      String DEFAULT '',
    schema_version  UInt32,
    updated_at      DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(committed_at)
ORDER BY (repo, commit_hash, file_path);

-- ----------------------------------------------------------------------------
-- 2. file_week_metrics
-- Churn, activity and entropy contribution per file/repository/week.
-- Logical key: (repo, week_start, file_path)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS file_week_metrics
(
    repo             String,
    week_start       Date,
    file_path        String,
    churn_abs        Float64,
    churn_rel        Float64,
    delete_ratio     Float64,
    churn_count      UInt32,
    n_authors        UInt32,
    entropy_contrib  Float64,
    updated_at       DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (repo, week_start, file_path);

-- ----------------------------------------------------------------------------
-- 3. file_week_risk
-- Risk score produced by the MLlib job.
-- Logical key: (repo, week_start, file_path)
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
ORDER BY (repo, week_start, file_path);

-- ----------------------------------------------------------------------------
-- 4. repo_week_entropy
-- Normalized entropy per repository/week.
-- Logical key: (repo, week_start)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS repo_week_entropy
(
    repo          String,
    week_start    Date,
    n_files       UInt32,
    total_churn   Float64,
    entropy_norm  Float64,
    updated_at    DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (repo, week_start);

-- ----------------------------------------------------------------------------
-- 5. daily_activity
-- Aggregate of commit activity by repository/day/author.
-- Logical key: (repo, day, author_email)
-- Aggregate states:
--   commits -> uniqExact over commit_hash (repeated loads do not inflate)
--   added   -> sum state
--   deleted -> sum state
--   author_name -> max only for display; email remains the identity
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
ORDER BY (repo, day, author_email);

-- Materialized View feeding daily_activity at INSERT time.
-- It intentionally does not deduplicate: Spark must dropDuplicates before
-- writing the source table. Repeated source INSERTs will inflate added/deleted.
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

-- ============================================================================
-- Verification for ReplacingMergeTree replacement and Materialized View
-- aggregation. DESTRUCTIVE: truncates the two tables used by the checks.
--
-- Run:
--   docker exec clickhouse clickhouse-client --multiquery < storage/clickhouse/test_dedupe.sql
--
-- Expected output: 1
-- ============================================================================

TRUNCATE TABLE file_changes;
TRUNCATE TABLE daily_activity;

-- ----------------------------------------------------------------------------
-- 1. ReplacingMergeTree: same logical key, newer updated_at wins.
-- ----------------------------------------------------------------------------
INSERT INTO file_changes
    (repo, commit_hash, file_path, committed_at, author_name, author_email,
     added_lines, deleted_lines, loc_after, is_bugfix, churn_type,
     schema_version, updated_at)
VALUES ('r1', 'h1', 'a.py', '2026-01-05 10:00:00', 'Alice', 'alice@example.com', 10, 2, 100, false, '', 1, '2026-01-05 10:00:01.000');

INSERT INTO file_changes
    (repo, commit_hash, file_path, committed_at, author_name, author_email,
     added_lines, deleted_lines, loc_after, is_bugfix, churn_type,
     schema_version, updated_at)
VALUES ('r1', 'h1', 'a.py', '2026-01-05 10:00:00', 'Alice', 'alice@example.com', 12, 3, 100, false, '', 1, '2026-01-05 10:00:02.000');

SELECT throwIf(
    (SELECT count()
     FROM file_changes FINAL
     WHERE repo = 'r1' AND commit_hash = 'h1' AND file_path = 'a.py') != 1,
    'ReplacingMergeTree did not collapse the duplicate key'
) FORMAT Null;

SELECT throwIf(
    (SELECT added_lines
     FROM file_changes FINAL
     WHERE repo = 'r1' AND commit_hash = 'h1' AND file_path = 'a.py'
     LIMIT 1) != 12,
    'ReplacingMergeTree did not keep the row with the newest updated_at'
) FORMAT Null;

-- ----------------------------------------------------------------------------
-- 2. Materialized View: aggregate by email, mergeable aggregate states.
-- Two different display names share bob@example.com and must form one row.
-- ----------------------------------------------------------------------------
TRUNCATE TABLE daily_activity;

INSERT INTO file_changes
    (repo, commit_hash, file_path, committed_at, author_name, author_email,
     added_lines, deleted_lines, loc_after, is_bugfix, churn_type,
     schema_version, updated_at)
VALUES ('r2', 'h2', 'b.py', '2026-01-06 09:00:00', 'Bob', 'bob@example.com', 5, 1, 50, false, '', 1, '2026-01-06 09:00:01.000');

INSERT INTO file_changes
    (repo, commit_hash, file_path, committed_at, author_name, author_email,
     added_lines, deleted_lines, loc_after, is_bugfix, churn_type,
     schema_version, updated_at)
VALUES ('r2', 'h3', 'c.py', '2026-01-06 09:30:00', 'Bobby', 'bob@example.com', 7, 2, 60, false, '', 1, '2026-01-06 09:30:01.000');

INSERT INTO file_changes
    (repo, commit_hash, file_path, committed_at, author_name, author_email,
     added_lines, deleted_lines, loc_after, is_bugfix, churn_type,
     schema_version, updated_at)
VALUES ('r2', 'h4', 'd.py', '2026-01-06 09:45:00', 'Robert', 'robert@example.com', 11, 4, 70, false, '', 1, '2026-01-06 09:45:01.000');

SELECT throwIf(
    (SELECT count()
     FROM (
         SELECT repo, day, author_email
         FROM daily_activity
         GROUP BY repo, day, author_email
     )) != 2,
    'Materialized View did not group by author_email'
) FORMAT Null;

SELECT throwIf(
    (SELECT uniqExactMerge(commits)
     FROM daily_activity
     WHERE repo = 'r2' AND day = '2026-01-06'
       AND author_email = 'bob@example.com') != 2,
    'Materialized View commit count is incorrect for bob@example.com'
) FORMAT Null;

SELECT throwIf(
    (SELECT sum(added)
     FROM daily_activity
     WHERE repo = 'r2' AND day = '2026-01-06'
       AND author_email = 'bob@example.com') != 12,
    'Materialized View added-lines sum is incorrect for bob@example.com'
) FORMAT Null;

SELECT throwIf(
    (SELECT sum(deleted)
     FROM daily_activity
     WHERE repo = 'r2' AND day = '2026-01-06'
       AND author_email = 'bob@example.com') != 3,
    'Materialized View deleted-lines sum is incorrect for bob@example.com'
) FORMAT Null;

SELECT throwIf(
    (SELECT uniqExactMerge(commits)
     FROM daily_activity
     WHERE repo = 'r2' AND day = '2026-01-06'
       AND author_email = 'robert@example.com') != 1,
    'Materialized View commit count is incorrect for robert@example.com'
) FORMAT Null;

SELECT throwIf(
    (SELECT sum(added)
     FROM daily_activity
     WHERE repo = 'r2' AND day = '2026-01-06'
       AND author_email = 'robert@example.com') != 11,
    'Materialized View added-lines sum is incorrect for robert@example.com'
) FORMAT Null;

-- Keep the test idempotent and leave the canonical tables empty.
TRUNCATE TABLE daily_activity;
TRUNCATE TABLE file_changes;

SELECT 1;

"""Các truy vấn chỉ đọc ClickHouse phục vụ Code Churn Analyzer API."""

from __future__ import annotations

import math
from datetime import date, datetime, timezone
from typing import Any

from .config import ConfiguredRepo, opaque_author_id
from .schemas import (
    AuthorActivityItem,
    FileRiskItem,
    RecordCounts,
    RepositoryItem,
    WeeklyChurnItem,
    WeeklyCommitsItem,
    WeeklyEntropyItem,
)


def _finite_float(value: Any) -> float | None:
    if value is None:
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _as_int_or_none(value: Any) -> int | None:
    if value is None:
        return None
    return int(value)


def _as_date(value: Any) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def read_pipeline_state(client: Any) -> tuple[RecordCounts, datetime | None]:
    """Đọc số lượng bản ghi và mốc updated_at mới nhất từ các bảng ClickHouse."""

    query = """
        SELECT
            (SELECT count() FROM file_changes) AS file_changes_count,
            (SELECT max(updated_at) FROM file_changes) AS file_changes_updated_at,
            (SELECT count() FROM file_week_metrics) AS file_week_metrics_count,
            (SELECT max(updated_at) FROM file_week_metrics) AS file_week_metrics_updated_at,
            (SELECT count() FROM file_week_risk) AS file_week_risk_count,
            (SELECT max(updated_at) FROM file_week_risk) AS file_week_risk_updated_at,
            (SELECT count() FROM repo_week_entropy) AS repo_week_entropy_count,
            (SELECT max(updated_at) FROM repo_week_entropy) AS repo_week_entropy_updated_at,
            (SELECT count() FROM daily_activity) AS daily_activity_count
    """

    row = client.query(query).first_row
    counts = RecordCounts(
        file_changes=int(row[0]),
        file_week_metrics=int(row[2]),
        file_week_risk=int(row[4]),
        repo_week_entropy=int(row[6]),
        daily_activity=int(row[8]),
        total=sum(int(row[index]) for index in (0, 2, 4, 6, 8)),
    )

    timestamps: list[datetime] = []
    for count, raw_timestamp in (
        (counts.file_changes, row[1]),
        (counts.file_week_metrics, row[3]),
        (counts.file_week_risk, row[5]),
        (counts.repo_week_entropy, row[7]),
    ):
        if count == 0 or not isinstance(raw_timestamp, datetime):
            continue
        if raw_timestamp.tzinfo is None:
            raw_timestamp = raw_timestamp.replace(tzinfo=timezone.utc)
        timestamps.append(raw_timestamp.astimezone(timezone.utc))

    return counts, max(timestamps) if timestamps else None


def query_repositories(
    client: Any,
    configured_repos: list[ConfiguredRepo],
) -> list[RepositoryItem]:
    """Hợp nhất danh sách repository có dữ liệu trong ClickHouse và config/repos.yaml."""

    sql = """
        SELECT
            repo,
            min(week_start) AS earliest_week,
            max(week_start) AS latest_week
        FROM (
            SELECT repo, week_start FROM repo_week_entropy
            UNION ALL
            SELECT repo, week_start FROM file_week_metrics
            UNION ALL
            SELECT repo, week_start FROM file_week_risk
            UNION ALL
            SELECT repo, toMonday(day) AS week_start FROM daily_activity
        )
        GROUP BY repo
        ORDER BY repo ASC
    """
    rows = client.query(sql).result_rows

    config_by_id = {item.repo_id: item for item in configured_repos}
    seen_in_ch: set[str] = set()
    result: list[RepositoryItem] = []

    for repo_id, raw_earliest, raw_latest in rows:
        repo_key = str(repo_id)
        seen_in_ch.add(repo_key)
        meta = config_by_id.get(repo_key)
        result.append(
            RepositoryItem(
                repo_id=repo_key,
                display_name=meta.display_name if meta else repo_key,
                clone_url=meta.clone_url if meta else "",
                description=meta.description if meta else "",
                enabled=meta.enabled if meta else True,
                earliest_week=_as_date(raw_earliest),
                latest_week=_as_date(raw_latest),
            )
        )

    for meta in configured_repos:
        if meta.repo_id in seen_in_ch:
            continue
        result.append(
            RepositoryItem(
                repo_id=meta.repo_id,
                display_name=meta.display_name,
                clone_url=meta.clone_url,
                description=meta.description,
                enabled=meta.enabled,
                earliest_week=None,
                latest_week=None,
            )
        )

    return result


def query_weekly_entropy(
    client: Any,
    repo: str,
    from_week: date | None = None,
    to_week: date | None = None,
) -> list[WeeklyEntropyItem]:
    """Lấy chuỗi Entropy chuẩn hóa theo tuần cho một repository."""

    conditions = ["repo = %(repo)s"]
    params: dict[str, Any] = {"repo": repo}
    if from_week is not None:
        conditions.append("week_start >= %(from_week)s")
        params["from_week"] = from_week
    if to_week is not None:
        conditions.append("week_start <= %(to_week)s")
        params["to_week"] = to_week

    sql = f"""
        SELECT
            repo,
            week_start,
            n_files,
            total_churn,
            entropy_raw,
            entropy_norm
        FROM repo_week_entropy FINAL
        WHERE {' AND '.join(conditions)}
        ORDER BY week_start ASC
    """
    rows = client.query(sql, parameters=params).result_rows

    return [
        WeeklyEntropyItem(
            repo=str(row[0]),
            week_start=_as_date(row[1]),  # type: ignore[arg-type]
            n_files=int(row[2]),
            total_churn=float(row[3]),
            entropy_raw=_finite_float(row[4]),
            entropy_norm=_finite_float(row[5]),
        )
        for row in rows
    ]


def query_risk_ranking(
    client: Any,
    repo: str,
    week: date,
    limit: int = 100,
) -> list[FileRiskItem]:
    """Lấy bảng xếp hạng rủi ro tệp theo tuần (join file_week_risk + file_week_metrics)."""

    sql = """
        SELECT
            r.repo AS repo,
            r.week_start AS week_start,
            r.file_path AS file_path,
            r.risk_score AS risk_score,
            m.churn_rel AS churn_rel,
            m.churn_abs AS churn_abs,
            m.churn_count AS churn_count,
            m.n_authors AS n_authors,
            m.entropy_contrib AS entropy_contrib,
            r.model_version AS model_version
        FROM (
            SELECT repo, week_start, file_path, risk_score, model_version
            FROM file_week_risk FINAL
            WHERE repo = %(repo)s AND week_start = %(week)s
        ) AS r
        LEFT JOIN (
            SELECT repo, week_start, file_path, churn_rel, churn_abs, churn_count, n_authors, entropy_contrib
            FROM file_week_metrics FINAL
            WHERE repo = %(repo)s AND week_start = %(week)s
        ) AS m
        ON r.repo = m.repo AND r.week_start = m.week_start AND r.file_path = m.file_path
        ORDER BY r.risk_score DESC, r.file_path ASC
        LIMIT %(limit)s
        SETTINGS join_use_nulls = 1
    """
    rows = client.query(
        sql,
        parameters={"repo": repo, "week": week, "limit": limit},
    ).result_rows

    return [
        FileRiskItem(
            repo=str(row[0]),
            week_start=_as_date(row[1]),  # type: ignore[arg-type]
            file_path=str(row[2]),
            risk_score=float(row[3]),
            churn_rel=_finite_float(row[4]),
            churn_abs=_finite_float(row[5]),
            churn_count=_as_int_or_none(row[6]),
            n_authors=_as_int_or_none(row[7]),
            entropy_contrib=_finite_float(row[8]),
            model_version=str(row[9]),
        )
        for row in rows
    ]


def query_weekly_churn(
    client: Any,
    repo: str,
    from_week: date | None = None,
    to_week: date | None = None,
) -> list[WeeklyChurnItem]:
    """Tổng hợp số dòng thêm/xóa theo tuần từ daily_activity."""

    conditions = ["repo = %(repo)s"]
    params: dict[str, Any] = {"repo": repo}
    if from_week is not None:
        conditions.append("toMonday(day) >= %(from_week)s")
        params["from_week"] = from_week
    if to_week is not None:
        conditions.append("toMonday(day) <= %(to_week)s")
        params["to_week"] = to_week

    sql = f"""
        SELECT
            toMonday(day) AS week_start,
            toUInt64(sum(added)) AS added,
            toUInt64(sum(deleted)) AS deleted
        FROM daily_activity
        WHERE {' AND '.join(conditions)}
        GROUP BY week_start
        ORDER BY week_start ASC
    """
    rows = client.query(sql, parameters=params).result_rows

    items: list[WeeklyChurnItem] = []
    for row in rows:
        added = int(row[1])
        deleted = int(row[2])
        items.append(
            WeeklyChurnItem(
                week_start=_as_date(row[0]),  # type: ignore[arg-type]
                added=added,
                deleted=deleted,
                churn_abs=added + deleted,
            )
        )
    return items


def query_weekly_commits(
    client: Any,
    repo: str,
    from_week: date | None = None,
    to_week: date | None = None,
) -> list[WeeklyCommitsItem]:
    """Tổng hợp số commit duy nhất (và bugfix_commits nếu có nhãn) theo tuần."""

    conditions = ["repo = %(repo)s"]
    params: dict[str, Any] = {"repo": repo}
    if from_week is not None:
        conditions.append("toMonday(day) >= %(from_week)s")
        params["from_week"] = from_week
    if to_week is not None:
        conditions.append("toMonday(day) <= %(to_week)s")
        params["to_week"] = to_week

    commits_sql = f"""
        SELECT
            toMonday(day) AS week_start,
            toUInt64(uniqExactMerge(commits)) AS commits
        FROM daily_activity
        WHERE {' AND '.join(conditions)}
        GROUP BY week_start
        ORDER BY week_start ASC
    """
    commit_rows = client.query(commits_sql, parameters=params).result_rows
    if not commit_rows:
        return []

    has_labels_sql = """
        SELECT count()
        FROM (
            SELECT 1
            FROM file_changes
            WHERE repo = %(repo)s AND isNotNull(is_bugfix)
            LIMIT 1
        )
    """
    has_labels = int(client.query(has_labels_sql, parameters={"repo": repo}).first_row[0]) > 0

    bugfix_by_week: dict[date, int | None] = {}
    if has_labels:
        fc_conditions = ["repo = %(repo)s"]
        if from_week is not None:
            fc_conditions.append("toMonday(toDate(committed_at)) >= %(from_week)s")
        if to_week is not None:
            fc_conditions.append("toMonday(toDate(committed_at)) <= %(to_week)s")

        bugfix_sql = f"""
            SELECT
                toMonday(toDate(committed_at)) AS week_start,
                countIf(isNotNull(is_bugfix)) AS labeled_rows,
                toUInt64(uniqExactIf(commit_hash, coalesce(is_bugfix, false))) AS bugfix_commits
            FROM file_changes FINAL
            WHERE {' AND '.join(fc_conditions)}
            GROUP BY week_start
        """
        for row in client.query(bugfix_sql, parameters=params).result_rows:
            wk = _as_date(row[0])
            if wk is None:
                continue
            labeled_rows = int(row[1])
            bugfix_by_week[wk] = int(row[2]) if labeled_rows > 0 else None

    result: list[WeeklyCommitsItem] = []
    for row in commit_rows:
        wk = _as_date(row[0])
        assert wk is not None
        result.append(
            WeeklyCommitsItem(
                week_start=wk,
                commits=int(row[1]),
                bugfix_commits=bugfix_by_week.get(wk) if has_labels else None,
            )
        )
    return result


def query_author_activity(
    client: Any,
    repo: str,
    from_week: date | None = None,
    to_week: date | None = None,
    limit: int = 8,
) -> list[AuthorActivityItem]:
    """Tổng hợp hoạt động theo tác giả từ daily_activity, ẩn author_email."""

    conditions = ["repo = %(repo)s"]
    params: dict[str, Any] = {"repo": repo, "limit": limit}
    if from_week is not None:
        conditions.append("toMonday(day) >= %(from_week)s")
        params["from_week"] = from_week
    if to_week is not None:
        conditions.append("toMonday(day) <= %(to_week)s")
        params["to_week"] = to_week

    sql = f"""
        SELECT
            author_email,
            max(author_name) AS author_name,
            toUInt64(uniqExactMerge(commits)) AS commits,
            toUInt64(sum(added)) AS added,
            toUInt64(sum(deleted)) AS deleted
        FROM daily_activity
        WHERE {' AND '.join(conditions)}
        GROUP BY author_email
        ORDER BY commits DESC, author_name ASC, author_email ASC
        LIMIT %(limit)s
    """
    rows = client.query(sql, parameters=params).result_rows

    items: list[AuthorActivityItem] = []
    for row in rows:
        email = str(row[0] or "")
        author_id = opaque_author_id(email)
        name = str(row[1] or "").strip() or author_id
        items.append(
            AuthorActivityItem(
                author_id=author_id,
                author_name=name,
                commits=int(row[2]),
                added=int(row[3]),
                deleted=int(row[4]),
            )
        )
    return items

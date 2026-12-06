"""Làm sạch dữ liệu sau parser, port từ ``processing/cleaning.py``.

Thứ tự bắt buộc: tính ``loc_after`` trên **raw trước khi lọc**, sau đó mới loại
merge/binary/0-line/path/bot/date và join ``loc_after`` vào. Nếu lọc trước khi
tính LOC, chuỗi first-parent sẽ bị đứt.
"""

from __future__ import annotations

from datetime import datetime
from functools import reduce
from operator import or_
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .paths import build_not_ignored_path_condition, normalize_file_path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_RULES_PATH = PROJECT_ROOT / "config" / "cleaning_rules.yaml"


def load_cleaning_rules(config_path: Path | str | None = None) -> dict[str, Any]:
    """Đọc tập quy tắc làm sạch từ file YAML."""
    path = Path(config_path) if config_path is not None else DEFAULT_RULES_PATH
    with path.open("r", encoding="utf-8") as handle:
        rules = yaml.safe_load(handle)
    if not isinstance(rules, dict):
        raise ValueError(f"Cleaning rules phải là mapping: {path}")
    return rules


def _build_not_bot_condition(bot_substrings: list[str]) -> F.Column:
    if not bot_substrings:
        return F.lit(True)

    lower_name = F.lower(F.coalesce(F.col("author_name"), F.lit("")))
    lower_email = F.lower(F.coalesce(F.col("author_email"), F.lit("")))

    bot_checks = [
        lower_name.contains(pattern.lower()) | lower_email.contains(pattern.lower())
        for pattern in bot_substrings
    ]
    return ~reduce(or_, bot_checks)


def _build_date_condition(
    rules: dict[str, Any],
    reference_time: datetime | None = None,
) -> F.Column:
    """Lọc outlier author_date (epoch 0 / năm tương lai)."""
    bounds = rules.get("date_bounds", {})
    min_date = bounds.get("min_date", "1990-01-01T00:00:00Z")
    drop_future = bounds.get("drop_future_dates", True)

    cond = F.col("author_date").isNotNull() & (
        F.col("author_date") >= F.to_timestamp(F.lit(min_date))
    )
    if drop_future:
        max_ts = (
            F.to_timestamp(F.lit(reference_time.isoformat()))
            if reference_time is not None
            else F.current_timestamp()
        )
        cond = cond & (F.col("author_date") <= max_ts)
    return cond


def clean_file_changes(
    df: DataFrame,
    rules: dict[str, Any],
    reference_time: datetime | None = None,
    df_loc: DataFrame | None = None,
    require_loc: bool = False,
) -> DataFrame:
    """Làm sạch bảng file_changes và join ``loc_after`` đã tính trước."""
    normalized = normalize_file_path(df)
    normalized = normalized.withColumn(
        "author_email", F.lower(F.trim(F.col("author_email")))
    ).withColumn("author_name", F.trim(F.col("author_name")))

    cleaned = normalized.filter(
        # 1. Loại tệp nhị phân (quy ước parser: NULL = binary)
        F.col("added_lines").isNotNull()
        & F.col("deleted_lines").isNotNull()
        # 2. Loại thay đổi 0 dòng (chmod / empty diff)
        & ~((F.col("added_lines") == 0) & (F.col("deleted_lines") == 0))
        # 3. Loại đường dẫn rỗng và vendor/lockfile/binary ext
        & (F.length(F.col("file_path")) > 0)
        & build_not_ignored_path_condition(rules)
        # 4. Loại tài khoản bot
        & _build_not_bot_condition(rules.get("bot_substrings", []))
        # 5. Loại outlier author_date
        & _build_date_condition(rules, reference_time)
    )

    # 6. Khử trùng lặp theo khóa logic (FR-06)
    cleaned = cleaned.dropDuplicates(["repo", "commit_hash", "file_path"])

    if df_loc is None:
        if require_loc:
            raise ValueError(
                "require_loc=True nhưng không có DataFrame loc; "
                "hãy chạy tính LOC trước."
            )
        return cleaned

    # Raw Parquet có cột loc_after toàn NULL; bỏ trước khi join để tránh trùng cột.
    cleaned = cleaned.drop("loc_after")
    loc = df_loc.select(
        "repo", "commit_hash", "file_path", "loc_after", "loc_confident"
    ).dropDuplicates(["repo", "commit_hash", "file_path"])
    joined = cleaned.join(loc, on=["repo", "commit_hash", "file_path"], how="left")

    if require_loc:
        missing = joined.filter(F.col("loc_after").isNull()).limit(1).count()
        if missing:
            raise ValueError(
                "Có file_change sạch nhưng không tìm thấy loc_after tương ứng; "
                "kiểm tra chuẩn hóa file_path hoặc phạm vi LOC."
            )

    return joined


def clean_commits(
    df_commits: DataFrame,
    df_clean_file_changes: DataFrame,
    rules: dict[str, Any],
    reference_time: datetime | None = None,
) -> DataFrame:
    """Làm sạch bảng commits và loại commit không còn file-change hợp lệ."""
    normalized = (
        df_commits.withColumn("author_email", F.lower(F.trim(F.col("author_email"))))
        .withColumn("author_name", F.trim(F.col("author_name")))
    )

    filtered = normalized.filter(
        # Guard phòng thủ: loại merge commit nếu nguồn raw không dùng --no-merges
        (F.size(F.col("parent_hashes")) <= 1)
        & _build_not_bot_condition(rules.get("bot_substrings", []))
        & _build_date_condition(rules, reference_time)
    ).dropDuplicates(["repo", "commit_hash"])

    # Chỉ giữ commit còn ít nhất 1 file_change hợp lệ (loại empty commits)
    valid_commit_keys = df_clean_file_changes.select("repo", "commit_hash").distinct()
    return filtered.join(valid_commit_keys, on=["repo", "commit_hash"], how="left_semi")


def clean_dataset(
    df_commits: DataFrame,
    df_file_changes: DataFrame,
    rules: dict[str, Any],
    reference_time: datetime | None = None,
    df_loc: DataFrame | None = None,
    require_loc: bool = False,
) -> tuple[DataFrame, DataFrame]:
    """Làm sạch đồng thời file_changes và commits sau khi đã có LOC."""
    merge_keys = (
        df_commits.filter(F.size(F.col("parent_hashes")) > 1)
        .select("repo", "commit_hash")
        .distinct()
    )
    df_fc_non_merge = df_file_changes.join(
        merge_keys, on=["repo", "commit_hash"], how="left_anti"
    )

    cleaned_fc = clean_file_changes(
        df_fc_non_merge,
        rules,
        reference_time,
        df_loc=df_loc,
        require_loc=require_loc,
    )
    cleaned_commits = clean_commits(df_commits, cleaned_fc, rules, reference_time)
    return cleaned_commits, cleaned_fc


def filter_counts(
    df_commits: DataFrame,
    df_file_changes: DataFrame,
    rules: dict[str, Any],
    reference_time: datetime | None = None,
) -> dict[str, int]:
    """Đếm số hàng khớp từng nhóm lọc trên raw (các nhóm có thể chồng lấn)."""
    normalized = normalize_file_path(df_file_changes)
    normalized = normalized.withColumn(
        "author_email", F.lower(F.trim(F.col("author_email")))
    ).withColumn("author_name", F.trim(F.col("author_name")))

    merge_keys = (
        df_commits.filter(F.size(F.col("parent_hashes")) > 1)
        .select("repo", "commit_hash")
        .distinct()
    )
    with_merge = normalized.join(
        merge_keys.withColumn("is_merge", F.lit(True)),
        on=["repo", "commit_hash"],
        how="left",
    ).withColumn("is_merge", F.coalesce(F.col("is_merge"), F.lit(False)))

    conditions = {
        "merge": F.col("is_merge"),
        "binary": F.col("added_lines").isNull() | F.col("deleted_lines").isNull(),
        "zero_lines": (F.col("added_lines") == 0) & (F.col("deleted_lines") == 0),
        "empty_path": F.length(F.col("file_path")) == 0,
        "ignored_path": ~build_not_ignored_path_condition(rules),
        "bot": ~_build_not_bot_condition(rules.get("bot_substrings", [])),
        "date": ~_build_date_condition(rules, reference_time),
    }

    aggregations = [
        F.sum(F.when(condition, 1).otherwise(0)).alias(name)
        for name, condition in conditions.items()
    ]
    row = with_merge.agg(*aggregations).first()

    counts: dict[str, int] = {
        name: int(row[name] or 0) for name in conditions
    }
    total = normalized.count()
    distinct = normalized.select("repo", "commit_hash", "file_path").distinct().count()
    counts["duplicate_rows"] = int(total - distinct)
    return counts

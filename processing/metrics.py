"""Tính churn tuyệt đối và churn tương đối theo (repo, week_start, file_path).

Module này chỉ chứa phép biến đổi DataFrame thuần, không đọc/ghi file và không
phụ thuộc streaming. Nhờ vậy có thể unit-test bằng DataFrame nhỏ và tái sử dụng
cho cả batch lẫn các job khác.

Quy ước:
- churn_abs = sum(added_lines + deleted_lines) sau khi khử trùng lặp theo khóa
  logic (repo, commit_hash, file_path).
- loc_after_week_end lấy từ commit cuối tuần theo (author_date, commit_hash).
  Đây là event time của Git, không phải thứ tự Kafka.
- loc_valid = loc_after_week_end IS NOT NULL AND loc_after_week_end >= 0.
- churn_rel = churn_abs / loc_after_week_end chỉ khi loc_valid và
  loc_after_week_end > 0; ngược lại NULL. Không thay NULL bằng 0.
"""

from __future__ import annotations

import re
from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# Thứ tự cột cố định giúp Parquet ổn định giữa các lần chạy.
FILE_CHANGE_COLUMNS = [
    "repo",
    "commit_hash",
    "file_path",
    "author_date",
    "author_email",
    "added_lines",
    "deleted_lines",
    "loc_after",
    "week_start",
]

FILE_WEEK_BASE_COLUMNS = [
    "repo",
    "week_start",
    "file_path",
    "churn_abs",
    "churn_rel",
    "churn_count",
    "n_authors",
    "loc_after_week_end",
    "loc_valid",
    "last_commit_hash",
    "updated_at",
]

FILE_WEEK_COLUMNS = [
    "repo",
    "week_start",
    "file_path",
    "churn_abs",
    "churn_rel",
    "churn_count",
    "n_authors",
    "loc_after_week_end",
    "loc_valid",
    "last_commit_hash",
    "entropy_contrib",
    "updated_at",
]

REPO_NAME_PATTERN = re.compile(r"^[A-Za-z0-9._-]+$")

UNIT_TOLERANCE = 1e-9


class MetricsValidationError(ValueError):
    """Dữ liệu đầu vào không thỏa quy ước churn."""


def validate_repo_name(repo: str) -> str:
    """Chặn tên repo có ký tự có thể tạo partition path không hợp lệ."""
    if not REPO_NAME_PATTERN.match(repo):
        raise ValueError(
            f"Tên repo không hợp lệ cho partition Parquet: {repo!r}. "
            "Chỉ cho phép chữ, số, dấu chấm, gạch dưới và gạch ngang."
        )
    return repo


def list_cleaned_repos(cleaned_root: Path | str) -> list[str]:
    """Liệt kê các repo có trong thư mục cleaned/file_changes."""
    root = Path(cleaned_root)
    if not root.is_dir():
        raise FileNotFoundError(f"Không tìm thấy thư mục cleaned: {root}")
    repos: list[str] = []
    for path in sorted(root.glob("repo=*")):
        if not path.is_dir():
            continue
        repo = path.name.removeprefix("repo=")
        validate_repo_name(repo)
        repos.append(repo)
    if not repos:
        raise FileNotFoundError(f"Không có partition repo=* trong {root}")
    return repos


def _coerce_week_start(df: DataFrame) -> DataFrame:
    if "week_start" not in df.columns:
        return df.withColumn(
            "week_start",
            F.to_date(F.date_trunc("week", F.col("author_date"))),
        )
    return df.withColumn("week_start", F.to_date(F.col("week_start")))


def read_file_changes(
    spark: SparkSession,
    cleaned_root: Path | str,
    repo: str | None = None,
    start_week: date | None = None,
    end_week: date | None = None,
) -> DataFrame:
    """Đọc bảng cleaned/file_changes, tùy chọn giới hạn repo và khoảng tuần.

    Khi truyền repo, chỉ các file thuộc repo=... được liệt kê nên Spark prune
    partition ngay từ bước lập kế hoạch đọc.
    """
    root = Path(cleaned_root)
    if repo is not None:
        validate_repo_name(repo)
        repo_dir = root / f"repo={repo}"
        files = sorted(repo_dir.glob("year=*/week_start=*/*.parquet"))
        if not files:
            raise FileNotFoundError(
                f"Không có Parquet file_changes cho repo={repo} trong {root}"
            )
        # basePath giúp Spark suy ra các cột partition repo/year/week_start
        # vì cleaned đã tách chúng khỏi nội dung file Parquet.
        df = spark.read.option(
            "basePath", root.as_posix()
        ).parquet(*[path.as_posix() for path in files])
        if "repo" not in df.columns:
            df = df.withColumn("repo", F.lit(repo))
    else:
        if not root.is_dir():
            raise FileNotFoundError(f"Không tìm thấy thư mục cleaned: {root}")
        df = spark.read.parquet(root.as_posix())

    missing = [name for name in FILE_CHANGE_COLUMNS if name not in df.columns]
    if missing:
        raise ValueError(
            "Thiếu cột bắt buộc trong cleaned/file_changes: "
            + ", ".join(missing)
        )

    df = df.select(*FILE_CHANGE_COLUMNS)
    df = _coerce_week_start(df)
    df = df.withColumn(
        "added_lines", F.col("added_lines").cast("long")
    ).withColumn("deleted_lines", F.col("deleted_lines").cast("long"))

    if start_week is not None:
        df = df.filter(F.col("week_start") >= F.lit(start_week))
    if end_week is not None:
        df = df.filter(F.col("week_start") <= F.lit(end_week))
    return df


def deduplicate_file_changes(df: DataFrame) -> DataFrame:
    """Khử trùng lặp theo khóa logic, phòng trường hợp replay/merge dữ liệu."""
    return df.dropDuplicates(["repo", "commit_hash", "file_path"])


def validate_file_changes(
    df: DataFrame, raise_on_error: bool = True
) -> dict[str, int]:
    """Kiểm tra các bất biến tối thiểu và trả về bộ đếm chất lượng.

    Hàm chạy một aggregation; ném MetricsValidationError nếu có hàng vi phạm
    và raise_on_error=True. Không tự sửa dữ liệu để tránh che giấu lỗi nguồn.
    """
    week_end = F.date_add(F.col("week_start"), 7)
    row = (
        df.agg(
            F.count(F.lit(1)).alias("rows"),
            F.sum(
                F.when(
                    F.col("added_lines").isNull()
                    | F.col("deleted_lines").isNull(),
                    1,
                ).otherwise(0)
            ).alias("null_lines"),
            F.sum(
                F.when(
                    (F.col("added_lines") < 0) | (F.col("deleted_lines") < 0),
                    1,
                ).otherwise(0)
            ).alias("negative_lines"),
            F.sum(
                F.when(
                    F.col("week_start").isNull()
                    | (F.dayofweek(F.col("week_start")) != 2),
                    1,
                ).otherwise(0)
            ).alias("bad_week_start"),
            F.sum(
                F.when(
                    F.col("author_date").isNull()
                    | (
                        F.col("author_date")
                        < F.col("week_start").cast("timestamp")
                    )
                    | (
                        F.col("author_date")
                        >= week_end.cast("timestamp")
                    ),
                    1,
                ).otherwise(0)
            ).alias("author_outside_week"),
            F.sum(
                F.when(
                    F.col("file_path").isNull()
                    | (F.length(F.col("file_path")) == 0),
                    1,
                ).otherwise(0)
            ).alias("empty_path"),
            F.sum(
                F.when(F.col("commit_hash").isNull(), 1).otherwise(0)
            ).alias("null_commit"),
        )
        .first()
        .asDict()
    )
    stats = {key: int(value or 0) for key, value in row.items()}
    failures = {
        key: value
        for key, value in stats.items()
        if key != "rows" and value > 0
    }
    stats["invalid_rows"] = sum(failures.values())
    if failures and raise_on_error:
        detail = ", ".join(f"{key}={value}" for key, value in failures.items())
        raise MetricsValidationError(
            f"Dữ liệu file_changes vi phạm quy ước: {detail}"
        )
    return stats


def build_file_week(df: DataFrame) -> DataFrame:
    """Gộp file_changes thành một hàng cho mỗi (repo, week_start, file_path).

    Đầu vào phải đã được khử trùng lặp theo khóa logic. Hàm không lọc bỏ
    churn_abs = 0 vì entropy cần biết tuần có tồn tại nhưng không có churn
    dương (khi đó n_files = 0).
    """
    ordering = F.struct(F.col("author_date"), F.col("commit_hash"))
    churn = (
        F.coalesce(F.col("added_lines"), F.lit(0))
        + F.coalesce(F.col("deleted_lines"), F.lit(0))
    ).cast("long")

    result = (
        df.withColumn("_churn", churn)
        .groupBy("repo", "week_start", "file_path")
        .agg(
            F.sum("_churn").cast("long").alias("churn_abs"),
            F.count(F.lit(1)).cast("long").alias("churn_count"),
            F.countDistinct("author_email").cast("long").alias("n_authors"),
            F.max_by("loc_after", ordering).alias("loc_after_week_end"),
            F.max_by("commit_hash", ordering).alias("last_commit_hash"),
        )
    )

    loc = F.col("loc_after_week_end")
    result = result.withColumn(
        "loc_valid", loc.isNotNull() & (loc >= 0)
    ).withColumn(
        "churn_rel",
        F.when(
            F.col("loc_valid") & (loc > 0),
            F.col("churn_abs").cast("double") / loc.cast("double"),
        ),
    )
    result = result.withColumn("updated_at", F.current_timestamp())
    return result.select(*FILE_WEEK_BASE_COLUMNS)


def attach_delete_ratio(
    file_week: DataFrame, file_changes: DataFrame
) -> DataFrame:
    """Gắn `delete_ratio = sum(deleted_lines) / churn_abs` (DEC-22).

    `file_changes` phải là cùng tập đã dedupe dùng để dựng `file_week`.
    Giá trị NULL khi `churn_abs = 0` hoặc không xác định; không thay bằng 0.
    Không thêm cột tổng `deleted_lines` vào output.
    """
    deleted = file_changes.groupBy("repo", "week_start", "file_path").agg(
        F.sum(F.coalesce(F.col("deleted_lines"), F.lit(0)))
        .cast("long")
        .alias("_deleted_lines")
    )
    joined = file_week.join(
        deleted, on=["repo", "week_start", "file_path"], how="left"
    )
    valid = (
        F.col("churn_abs").isNotNull()
        & (F.col("churn_abs") > 0)
        & F.col("_deleted_lines").isNotNull()
    )
    ratio = F.when(
        valid,
        F.col("_deleted_lines").cast("double")
        / F.col("churn_abs").cast("double"),
    )
    return joined.withColumn("delete_ratio", ratio).drop("_deleted_lines")


def collect_delete_ratio_quality(df: DataFrame) -> dict[str, int | float]:
    """Đếm NULL và kiểm tra miền [0,1] của `delete_ratio` (DEC-22)."""

    row = (
        df.agg(
            F.count(F.lit(1)).alias("rows"),
            F.sum(
                F.when(F.col("delete_ratio").isNull(), 1).otherwise(0)
            ).alias("delete_ratio_null"),
            F.min(F.col("delete_ratio")).alias("delete_ratio_min"),
            F.max(F.col("delete_ratio")).alias("delete_ratio_max"),
        )
        .first()
        .asDict()
    )
    stats: dict[str, int | float] = {
        "delete_ratio_rows": int(row["rows"] or 0),
        "delete_ratio_null": int(row["delete_ratio_null"] or 0),
    }
    if row["delete_ratio_min"] is not None:
        stats["delete_ratio_min"] = float(row["delete_ratio_min"])
    if row["delete_ratio_max"] is not None:
        stats["delete_ratio_max"] = float(row["delete_ratio_max"])

    if stats.get("delete_ratio_min", 0.0) < -UNIT_TOLERANCE:
        raise MetricsValidationError(
            f"delete_ratio nhỏ hơn 0: {stats['delete_ratio_min']}"
        )
    if stats.get("delete_ratio_max", 0.0) > 1 + UNIT_TOLERANCE:
        raise MetricsValidationError(
            f"delete_ratio lớn hơn 1: {stats['delete_ratio_max']}"
        )
    return stats


def assert_unique_file_week(df: DataFrame) -> None:
    """Bảo đảm khóa (repo, week_start, file_path) là duy nhất."""
    duplicate = (
        df.groupBy("repo", "week_start", "file_path")
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )
    if duplicate:
        raise MetricsValidationError(
            "Phát hiện khóa (repo, week_start, file_path) bị trùng sau khi gộp."
        )


def collect_file_week_quality(df: DataFrame) -> dict[str, int | float]:
    """Đếm các trường hợp biên của file_week để đưa vào report."""
    row = (
        df.agg(
            F.count(F.lit(1)).alias("file_week_rows"),
            F.sum(F.col("churn_abs")).alias("churn_total"),
            F.sum(
                F.when(F.col("loc_after_week_end").isNull(), 1).otherwise(0)
            ).alias("loc_null"),
            F.sum(
                F.when(F.col("loc_after_week_end") < 0, 1).otherwise(0)
            ).alias("loc_negative"),
            F.sum(
                F.when(F.col("loc_after_week_end") == 0, 1).otherwise(0)
            ).alias("loc_zero"),
            F.sum(
                F.when(F.col("churn_rel").isNull(), 1).otherwise(0)
            ).alias("churn_rel_null"),
        )
        .first()
        .asDict()
    )
    return {
        key: (float(value) if isinstance(value, float) else int(value or 0))
        for key, value in row.items()
    }

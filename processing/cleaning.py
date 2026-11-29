"""Làm sạch dữ liệu Parquet sau tầng churn-parser bằng PySpark DataFrame API.

Chạy batch theo từng repository để tối ưu bộ nhớ trên máy 16 GB RAM,
xuất kết quả chuẩn Parquet (nén ZSTD, partition theo repo/year/week_start)
vào thư mục `data/cleaned`.
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime
from functools import reduce
from operator import or_
from pathlib import Path
from typing import Any

# Thiết lập Python executable cho PySpark worker và driver
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from processing.path_rules import (
    build_not_ignored_path_condition,
    normalize_file_path,
)
from processing.spark import configure_console_encoding, create_spark_session


PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_RULES_PATH = PROJECT_ROOT / "config" / "cleaning_rules.yaml"
DEFAULT_INPUT_ROOT = PROJECT_ROOT / "data" / "parquet"
DEFAULT_OUTPUT_ROOT = PROJECT_ROOT / "data" / "cleaned"
DEFAULT_LOC_ROOT = PROJECT_ROOT / "data" / "loc"


def load_cleaning_rules(config_path: Path | str | None = None) -> dict[str, Any]:
    """Đọc tập quy tắc làm sạch từ file YAML."""
    path = Path(config_path) if config_path is not None else DEFAULT_RULES_PATH
    with path.open("r", encoding="utf-8") as handle:
        return yaml.safe_load(handle)


def _build_not_bot_condition(bot_substrings: list[str]) -> F.Column:
    """Tạo điều kiện lọc bỏ commit/bản ghi đến từ tài khoản bot."""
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
    """Làm sạch bảng file_changes và join `loc_after` đã tính trước.

    `loc_after` phải được tính trên dữ liệu thô trước mọi bộ lọc để không làm
    đứt chuỗi first-parent. Sau khi đã có kết quả, join vào sau bước lọc là an
    toàn và rẻ hơn.
    """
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
        # 3. Loại đường dẫn không rỗng và không thuộc vendor/lockfile/binary ext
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
                "hãy chạy processing.loc trước."
            )
        return cleaned

    # Raw Parquet có cột loc_after toàn NULL; bỏ trước khi join để tránh trùng cột.
    cleaned = cleaned.drop("loc_after")
    loc = df_loc.select(
        "repo", "commit_hash", "file_path", "loc_after"
    ).dropDuplicates(["repo", "commit_hash", "file_path"])
    joined = cleaned.join(loc, on=["repo", "commit_hash", "file_path"], how="left")

    if require_loc:
        missing = joined.filter(F.col("loc_after").isNull()).limit(1).count()
        if missing:
            raise ValueError(
                "Có file_change sạch nhưng không tìm thấy loc_after tương ứng; "
                "kiểm tra chuẩn hóa file_path hoặc phạm vi data/loc."
            )

    return joined


def clean_commits(
    df_commits: DataFrame,
    df_clean_file_changes: DataFrame,
    rules: dict[str, Any],
    reference_time: datetime | None = None,
) -> DataFrame:
    """Làm sạch bảng commits và loại bỏ các commit rỗng sau khi lọc tệp."""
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

    # Chỉ giữ lại commit còn ít nhất 1 file_change hợp lệ (loại empty commits)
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
    """Làm sạch đồng thời file_changes và commits.

    Merge commit bị loại khỏi cả hai bảng sau khi `loc_after` đã được tính
    riêng, tránh các hàng file_changes mồ côi của merge.
    """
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


def _read_repo_dataset(
    spark: SparkSession,
    repo_dir: Path,
    dataset_name: str,
) -> DataFrame | None:
    """Đọc toàn bộ fragment Parquet của một dataset thuộc 1 repo."""
    files = list(repo_dir.glob(f"year=*/week_start=*/{dataset_name}/*.parquet"))
    if not files:
        return None

    # Sử dụng danh sách file POSIX '/' để tránh lỗi escape '\' trên Hadoop Windows
    file_paths = [p.as_posix() for p in files]

    # Đọc trực tiếp không dùng basePath để tránh xung đột cột repo đã có trong schema
    df = spark.read.parquet(*file_paths)

    # Đảm bảo có đủ 2 cột partition theo quy ước tuần ISO
    if "week_start" not in df.columns:
        df = df.withColumn(
            "week_start",
            F.date_format(F.date_trunc("week", F.col("author_date")), "yyyy-MM-dd"),
        )
    if "year" not in df.columns:
        df = df.withColumn(
            "year",
            F.year(F.date_trunc("week", F.col("author_date"))),
        )

    return df


def _read_repo_loc(
    spark: SparkSession,
    loc_root: Path,
    repo_name: str,
) -> DataFrame | None:
    """Đọc toàn bộ fragment `loc_after` của một repo."""
    repo_loc_dir = loc_root / f"repo={repo_name}"
    files = sorted(repo_loc_dir.glob("*.parquet"))
    if not files:
        return None
    return spark.read.parquet(*[p.as_posix() for p in files])


def clean_repository(
    spark: SparkSession,
    output_root: Path,
    repo_dir: Path,
    rules: dict[str, Any],
    loc_root: Path = DEFAULT_LOC_ROOT,
    require_loc: bool = True,
) -> dict[str, Any]:
    """Đọc, làm sạch và ghi Parquet cho đúng 1 repository để tiết kiệm RAM."""
    repo_name = repo_dir.name.removeprefix("repo=")
    print(f"--- Đang bắt đầu xử lý {repo_name} ---")

    df_commits = _read_repo_dataset(spark, repo_dir, "commits")
    df_fc = _read_repo_dataset(spark, repo_dir, "file_changes")

    if df_commits is None or df_fc is None:
        print(f"[{repo_name}] Bỏ qua vì không có đầy đủ dataset commits và file_changes.")
        return {
            "repo": repo_name,
            "status": "skipped",
        }

    df_loc = _read_repo_loc(spark, loc_root, repo_name)
    if df_loc is None and require_loc:
        raise FileNotFoundError(
            f"[{repo_name}] Không tìm thấy data/loc. "
            "Chạy processing.loc trước hoặc dùng --no-loc."
        )

    cleaned_commits, cleaned_fc = clean_dataset(
        df_commits,
        df_fc,
        rules,
        df_loc=df_loc,
        require_loc=require_loc,
    )

    # Gom theo khóa partition trước khi ghi để tránh tạo nhiều file nhỏ trên mỗi tuần
    (
        cleaned_fc.repartition(8, "repo", "year", "week_start")
        .write.mode("overwrite")
        .partitionBy("repo", "year", "week_start")
        .parquet(str(output_root / "file_changes"))
    )
    (
        cleaned_commits.repartition(8, "repo", "year", "week_start")
        .write.mode("overwrite")
        .partitionBy("repo", "year", "week_start")
        .parquet(str(output_root / "commits"))
    )

    print(f"[{repo_name}] Đã làm sạch và xuất Parquet thành công.")
    return {
        "repo": repo_name,
        "status": "success",
        "loc": df_loc is not None,
    }


def main() -> None:
    """CLI chạy làm sạch dữ liệu Parquet từ data/parquet -> data/cleaned."""
    configure_console_encoding()
    parser = argparse.ArgumentParser(description="Clean parsed Parquet datasets with PySpark")
    parser.add_argument("--input-root", type=Path, default=DEFAULT_INPUT_ROOT)
    parser.add_argument("--output-root", type=Path, default=DEFAULT_OUTPUT_ROOT)
    parser.add_argument("--loc-root", type=Path, default=DEFAULT_LOC_ROOT)
    parser.add_argument("--rules", type=Path, default=DEFAULT_RULES_PATH)
    parser.add_argument("--repo", action="append", default=[], help="Lọc theo tên thư mục repo=*")
    parser.add_argument("--driver-memory", default="4g")
    parser.add_argument(
        "--cores",
        type=int,
        default=0,
        help="Số lõi Spark dùng (0 = tất cả). Dùng khi chạy song song nhiều repo.",
    )
    parser.add_argument("--shuffle-partitions", type=int, default=8)
    parser.add_argument(
        "--no-loc",
        action="store_true",
        help="Cho phép chạy khi chưa có data/loc (loc_after sẽ NULL).",
    )
    args = parser.parse_args()

    rules = load_cleaning_rules(args.rules)
    args.output_root.mkdir(parents=True, exist_ok=True)
    if not args.no_loc and not args.loc_root.is_dir():
        raise FileNotFoundError(
            f"Không tìm thấy thư mục loc: {args.loc_root}. "
            "Chạy processing.loc trước hoặc dùng --no-loc."
        )

    repo_dirs = sorted(p for p in args.input_root.glob("repo=*") if p.is_dir())
    if args.repo:
        targets = {r if r.startswith("repo=") else f"repo={r}" for r in args.repo}
        repo_dirs = [p for p in repo_dirs if p.name in targets]

    master = "local[*]" if args.cores <= 0 else f"local[{args.cores}]"
    spark = create_spark_session(
        driver_memory=args.driver_memory,
        shuffle_partitions=args.shuffle_partitions,
        app_name="churn-data-cleaning",
        master=master,
    )
    try:
        for repo_dir in repo_dirs:
            clean_repository(
                spark,
                args.output_root,
                repo_dir,
                rules,
                loc_root=args.loc_root,
                require_loc=not args.no_loc,
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

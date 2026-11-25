"""Làm sạch dữ liệu Parquet sau tầng churn-parser bằng PySpark DataFrame API.

Chạy batch theo từng repository để tối ưu bộ nhớ trên máy 16 GB RAM,
xuất kết quả chuẩn Parquet (nén ZSTD, partition theo repo/year/week_start)
vào thư mục `data/data đã clean`.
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

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_RULES_PATH = PROJECT_ROOT / "config" / "cleaning_rules.yaml"
DEFAULT_INPUT_ROOT = PROJECT_ROOT / "data" / "parquet"
DEFAULT_OUTPUT_ROOT = PROJECT_ROOT / "data" / "cleaned"


def _parse_simple_yaml(text: str) -> dict[str, Any]:
    """Parser tối giản cho cấu trúc YAML phẳng/danh sách khi chưa cài PyYAML."""
    result: dict[str, Any] = {}
    current_key: str | None = None

    for raw_line in text.splitlines():
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if stripped.startswith("- ") and current_key is not None:
            item = stripped[2:].strip().strip('"').strip("'")
            if not isinstance(result[current_key], list):
                result[current_key] = []
            result[current_key].append(item)
            continue

        indent = len(raw_line) - len(raw_line.lstrip(" "))
        key, _, val = stripped.partition(":")
        key = key.strip()
        val = val.strip()

        if indent == 0:
            current_key = key
            if not val:
                result[key] = {}
            elif val.lower() in {"true", "false"}:
                result[key] = val.lower() == "true"
            else:
                result[key] = val.strip('"').strip("'")
        elif current_key is not None and isinstance(result.get(current_key), dict):
            if val.lower() in {"true", "false"}:
                result[current_key][key] = val.lower() == "true"
            else:
                result[current_key][key] = val.strip('"').strip("'")

    return result


def load_cleaning_rules(config_path: Path | str | None = None) -> dict[str, Any]:
    """Đọc tập quy tắc làm sạch từ file YAML."""
    path = Path(config_path) if config_path is not None else DEFAULT_RULES_PATH
    text = path.read_text(encoding="utf-8")
    try:
        import yaml

        return yaml.safe_load(text)
    except ModuleNotFoundError:
        return _parse_simple_yaml(text)


def create_spark_session(
    app_name: str = "churn-data-cleaning",
    driver_memory: str = "4g",
    shuffle_partitions: int = 8,
) -> SparkSession:
    """Khởi tạo SparkSession tối ưu cho máy cá nhân 16 GB RAM."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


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


def _build_not_ignored_path_condition(rules: dict[str, Any]) -> F.Column:
    """Lọc bỏ tệp nhị phân theo đuôi, thư mục sinh tự động và lockfile."""
    lower_path = F.lower(F.col("file_path"))
    path_segments = F.split(lower_path, "/")
    filename = F.element_at(path_segments, -1)

    cond = F.lit(True)

    ignored_dirs = [d.lower() for d in rules.get("ignored_directories", [])]
    if ignored_dirs:
        cond = cond & ~F.arrays_overlap(
            path_segments,
            F.array(*[F.lit(d) for d in ignored_dirs]),
        )

    ignored_files = [f.lower() for f in rules.get("ignored_filenames", [])]
    if ignored_files:
        cond = cond & ~filename.isin(ignored_files)

    ignored_suffixes = [
        s.lower()
        for s in (
            rules.get("ignored_suffixes", []) + rules.get("binary_extensions", [])
        )
    ]
    if ignored_suffixes:
        suffix_checks = [filename.endswith(suffix) for suffix in ignored_suffixes]
        cond = cond & ~reduce(or_, suffix_checks)

    return cond


def clean_file_changes(
    df: DataFrame,
    rules: dict[str, Any],
    reference_time: datetime | None = None,
) -> DataFrame:
    """Làm sạch bảng file_changes bằng các phép biến đổi PySpark chuẩn."""
    normalized = (
        df.withColumn(
            "file_path",
            F.regexp_replace(
                F.regexp_replace(F.trim(F.col("file_path")), r"^\./+", ""),
                r"/+",
                "/",
            ),
        )
        .withColumn("author_email", F.lower(F.trim(F.col("author_email"))))
        .withColumn("author_name", F.trim(F.col("author_name")))
    )

    cleaned = normalized.filter(
        # 1. Loại tệp nhị phân (quy ước parser: NULL = binary)
        F.col("added_lines").isNotNull()
        & F.col("deleted_lines").isNotNull()
        # 2. Loại thay đổi 0 dòng (chmod / empty diff)
        & ~((F.col("added_lines") == 0) & (F.col("deleted_lines") == 0))
        # 3. Loại đường dẫn không rỗng và không thuộc vendor/lockfile/binary ext
        & (F.length(F.col("file_path")) > 0)
        & _build_not_ignored_path_condition(rules)
        # 4. Loại tài khoản bot
        & _build_not_bot_condition(rules.get("bot_substrings", []))
        # 5. Loại outlier author_date
        & _build_date_condition(rules, reference_time)
    )

    # 6. Khử trùng lặp theo khóa logic (FR-06)
    return cleaned.dropDuplicates(["repo", "commit_hash", "file_path"])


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
) -> tuple[DataFrame, DataFrame]:
    """Làm sạch đồng thời file_changes và commits."""
    cleaned_fc = clean_file_changes(df_file_changes, rules, reference_time)
    cleaned_commits = clean_commits(df_commits, cleaned_fc, rules, reference_time)
    return cleaned_commits, cleaned_fc


def _read_repo_dataset(
    spark: SparkSession,
    input_root: Path,
    repo_dir: Path,
    dataset_name: str,
) -> DataFrame | None:
    """Đọc toàn bộ fragment Parquet của một dataset thuộc 1 repo."""
    pattern = str(repo_dir / "year=*" / "week_start=*" / dataset_name / "*.parquet")
    has_files = any(repo_dir.glob(f"year=*/week_start=*/{dataset_name}/*.parquet"))
    if not has_files:
        return None
    return (
        spark.read.option("basePath", str(input_root))
        .parquet(pattern)
    )


def clean_repository(
    spark: SparkSession,
    input_root: Path,
    output_root: Path,
    repo_dir: Path,
    rules: dict[str, Any],
) -> dict[str, int]:
    """Đọc, làm sạch và ghi Parquet cho đúng 1 repository để tiết kiệm RAM."""
    repo_name = repo_dir.name
    df_commits = _read_repo_dataset(spark, input_root, repo_dir, "commits")
    df_fc = _read_repo_dataset(spark, input_root, repo_dir, "file_changes")

    if df_commits is None or df_fc is None:
        return {
            "repo": repo_name,
            "raw_commits": 0,
            "clean_commits": 0,
            "raw_file_changes": 0,
            "clean_file_changes": 0,
        }

    raw_commits_count = df_commits.count()
    raw_fc_count = df_fc.count()

    cleaned_commits, cleaned_fc = clean_dataset(df_commits, df_fc, rules)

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

    # Đếm lại từ dữ liệu đã ghi để không phải giữ cache lớn trong RAM
    clean_fc_count = spark.read.parquet(
        str(output_root / "file_changes" / repo_name)
    ).count()
    clean_commits_count = spark.read.parquet(
        str(output_root / "commits" / repo_name)
    ).count()

    return {
        "repo": repo_name,
        "raw_commits": raw_commits_count,
        "clean_commits": clean_commits_count,
        "raw_file_changes": raw_fc_count,
        "clean_file_changes": clean_fc_count,
    }


def main() -> None:
    """CLI chạy làm sạch dữ liệu Parquet từ data/parquet -> data/data đã clean."""
    parser = argparse.ArgumentParser(description="Clean parsed Parquet datasets with PySpark")
    parser.add_argument("--input-root", type=Path, default=DEFAULT_INPUT_ROOT)
    parser.add_argument("--output-root", type=Path, default=DEFAULT_OUTPUT_ROOT)
    parser.add_argument("--rules", type=Path, default=DEFAULT_RULES_PATH)
    parser.add_argument("--repo", action="append", default=[], help="Lọc theo tên thư mục repo=*")
    parser.add_argument("--driver-memory", default="4g")
    args = parser.parse_args()

    rules = load_cleaning_rules(args.rules)
    args.output_root.mkdir(parents=True, exist_ok=True)

    repo_dirs = sorted(p for p in args.input_root.glob("repo=*") if p.is_dir())
    if args.repo:
        targets = {r if r.startswith("repo=") else f"repo={r}" for r in args.repo}
        repo_dirs = [p for p in repo_dirs if p.name in targets]

    spark = create_spark_session(driver_memory=args.driver_memory)
    try:
        for repo_dir in repo_dirs:
            stats = clean_repository(spark, args.input_root, args.output_root, repo_dir, rules)
            print(
                f"[{stats['repo']}] commits: {stats['raw_commits']} -> {stats['clean_commits']} | "
                f"file_changes: {stats['raw_file_changes']} -> {stats['clean_file_changes']}"
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

"""Integration nhỏ cho build_metrics: ghi idempotent và scope tuần (FR-06, FR-07)."""

import json
from datetime import date, datetime
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from processing.build_metrics import run_build
from processing.spark import create_spark_session

SCHEMA = StructType(
    [
        StructField("repo", StringType(), False),
        StructField("commit_hash", StringType(), False),
        StructField("file_path", StringType(), False),
        StructField("author_date", TimestampType(), False),
        StructField("author_email", StringType(), True),
        StructField("added_lines", LongType(), True),
        StructField("deleted_lines", LongType(), True),
        StructField("loc_after", LongType(), True),
        StructField("week_start", DateType(), False),
    ]
)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = create_spark_session(
        app_name="test-build-metrics",
        driver_memory="1g",
        shuffle_partitions=2,
        master="local[2]",
        local_dir=Path("data/_spark_tmp_test_build_metrics"),
        warehouse_dir=Path("data/_spark_warehouse_test_build_metrics"),
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def _cleaned_root(spark: SparkSession, tmp_path: Path) -> Path:
    w1 = date(2024, 1, 1)
    w2 = date(2024, 1, 8)
    rows = [
        ("r1", "c1", "a.py", datetime(2024, 1, 2), "a@x", 10, 2, 100, w1),
        ("r1", "c2", "a.py", datetime(2024, 1, 3), "b@x", 5, 1, 120, w1),
        ("r1", "c3", "b.py", datetime(2024, 1, 3), "a@x", 0, 4, 0, w1),
        ("r1", "c4", "a.py", datetime(2024, 1, 9), "a@x", 7, 0, 130, w2),
    ]
    df = spark.createDataFrame(rows, schema=SCHEMA).withColumn(
        "year", F.year("week_start")
    )
    root = tmp_path / "cleaned" / "file_changes"
    df.write.mode("overwrite").partitionBy(
        "repo", "year", "week_start"
    ).parquet(str(root))
    return root


def test_full_build_is_idempotent(spark: SparkSession, tmp_path: Path) -> None:
    cleaned = _cleaned_root(spark, tmp_path)
    output = tmp_path / "metrics"

    first = run_build(
        spark,
        cleaned,
        output,
        ["r1"],
        strict=True,
        shuffle_partitions=2,
    )
    assert first["mode"] == "full"
    assert first["totals"]["file_week_rows"] == 3
    assert first["totals"]["entropy_rows"] == 2

    file_week = spark.read.parquet(str(output / "file_week"))
    assert file_week.count() == 3
    assert set(file_week.columns) >= {
        "churn_abs",
        "churn_rel",
        "entropy_contrib",
        "loc_valid",
        "last_commit_hash",
    }
    entropy = spark.read.parquet(str(output / "repo_week_entropy"))
    assert entropy.count() == 2
    assert (output / "file_week" / "_SUCCESS").is_file()
    assert (output / "_meta" / "run.json").is_file()

    second = run_build(
        spark,
        cleaned,
        output,
        ["r1"],
        strict=True,
        shuffle_partitions=2,
    )
    assert second["totals"]["file_week_rows"] == 3
    assert spark.read.parquet(str(output / "file_week")).count() == 3
    assert spark.read.parquet(str(output / "repo_week_entropy")).count() == 2

    with (output / "_meta" / "run.json").open(encoding="utf-8") as handle:
        meta = json.load(handle)
    assert meta["metrics_schema_version"] == 1


def test_scoped_build_writes_only_week_range(
    spark: SparkSession, tmp_path: Path
) -> None:
    cleaned = _cleaned_root(spark, tmp_path)
    output = tmp_path / "metrics_scoped"
    meta = run_build(
        spark,
        cleaned,
        output,
        ["r1"],
        start_week=date(2024, 1, 8),
        end_week=date(2024, 1, 8),
        strict=True,
        shuffle_partitions=2,
    )
    assert meta["mode"] == "scoped"
    file_week = spark.read.parquet(str(output / "file_week"))
    assert file_week.count() == 1
    assert file_week.first()["week_start"] == date(2024, 1, 8)

    # Entropy được tính lại toàn repo để thay thế partition repo an toàn.
    entropy = spark.read.parquet(str(output / "repo_week_entropy"))
    assert entropy.count() == 2

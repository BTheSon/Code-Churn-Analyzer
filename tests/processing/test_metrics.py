"""Unit tests cho churn tuyệt đối/tương đối (FR-01, FR-02)."""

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

from processing.metrics import (
    MetricsValidationError,
    attach_delete_ratio,
    build_file_week,
    collect_delete_ratio_quality,
    deduplicate_file_changes,
    read_file_changes,
    validate_file_changes,
    validate_repo_name,
)
from processing.spark import create_spark_session

FILE_CHANGES_SCHEMA = StructType(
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
        app_name="test-metrics",
        driver_memory="1g",
        shuffle_partitions=2,
        master="local[2]",
        local_dir=Path("data/_spark_tmp_test_metrics"),
        warehouse_dir=Path("data/_spark_warehouse_test_metrics"),
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def _rows() -> list[tuple]:
    w1 = date(2024, 1, 1)
    w2 = date(2024, 1, 8)
    return [
        # c1 + c2 cùng tệp trong tuần 1
        ("r1", "c1", "src/a.py", datetime(2024, 1, 2, 9), "alice@x", 10, 2, 100, w1),
        ("r1", "c2", "src/a.py", datetime(2024, 1, 3, 9), "bob@x", 5, 1, 120, w1),
        # bản ghi trùng khóa c1 -> phải bị khử
        ("r1", "c1", "src/a.py", datetime(2024, 1, 2, 9), "alice@x", 10, 2, 100, w1),
        # loc_after = 0 -> churn_rel NULL nhưng loc_valid = true
        ("r1", "c2", "src/empty.py", datetime(2024, 1, 3, 10), "alice@x", 0, 4, 0, w1),
        # loc_after < 0 -> loc_valid = false, churn_rel NULL
        ("r1", "c3", "src/neg.py", datetime(2024, 1, 4, 10), "alice@x", 3, 0, -5, w1),
        # tuần 2
        ("r1", "c4", "src/a.py", datetime(2024, 1, 9, 9), "alice@x", 7, 0, 130, w2),
    ]


def test_deduplicate_and_build_file_week(spark: SparkSession) -> None:
    df = spark.createDataFrame(_rows(), schema=FILE_CHANGES_SCHEMA)
    deduped = deduplicate_file_changes(df)
    assert deduped.count() == 5

    result = {
        (row["week_start"], row["file_path"]): row
        for row in build_file_week(deduped).collect()
    }
    assert len(result) == 4

    a1 = result[(date(2024, 1, 1), "src/a.py")]
    assert a1["churn_abs"] == 18
    assert a1["churn_count"] == 2
    assert a1["n_authors"] == 2
    assert a1["loc_after_week_end"] == 120
    assert a1["last_commit_hash"] == "c2"
    assert a1["loc_valid"] is True
    assert a1["churn_rel"] == pytest.approx(18 / 120)

    empty = result[(date(2024, 1, 1), "src/empty.py")]
    assert empty["churn_abs"] == 4
    assert empty["loc_after_week_end"] == 0
    assert empty["loc_valid"] is True
    assert empty["churn_rel"] is None

    neg = result[(date(2024, 1, 1), "src/neg.py")]
    assert neg["loc_after_week_end"] == -5
    assert neg["loc_valid"] is False
    assert neg["churn_rel"] is None

    a2 = result[(date(2024, 1, 8), "src/a.py")]
    assert a2["churn_abs"] == 7
    assert a2["churn_rel"] == pytest.approx(7 / 130)


def test_attach_delete_ratio_uses_churn_abs_denominator(spark: SparkSession) -> None:
    w1 = date(2024, 1, 1)
    rows = _rows() + [
        # churn_abs = 0 -> delete_ratio NULL, không ghi 0
        ("r1", "c0", "src/zero.py", datetime(2024, 1, 2, 8), "alice@x", 0, 0, 10, w1),
    ]
    deduped = deduplicate_file_changes(
        spark.createDataFrame(rows, schema=FILE_CHANGES_SCHEMA)
    )
    file_week = attach_delete_ratio(build_file_week(deduped), deduped)
    result = {
        (row["week_start"], row["file_path"]): row for row in file_week.collect()
    }

    # a.py tuần 1: churn=18, deleted=2+1=3
    assert result[(w1, "src/a.py")]["delete_ratio"] == pytest.approx(3 / 18)
    # empty.py: churn=4, deleted=4
    assert result[(w1, "src/empty.py")]["delete_ratio"] == pytest.approx(1.0)
    # neg.py: churn=3, deleted=0
    assert result[(w1, "src/neg.py")]["delete_ratio"] == pytest.approx(0.0)
    # zero.py: churn=0 -> NULL
    assert result[(w1, "src/zero.py")]["delete_ratio"] is None

    stats = collect_delete_ratio_quality(file_week)
    assert stats["delete_ratio_rows"] == 5
    assert stats["delete_ratio_null"] == 1
    assert stats["delete_ratio_min"] == pytest.approx(0.0)
    assert stats["delete_ratio_max"] == pytest.approx(1.0)


def test_last_commit_tiebreak_by_hash(spark: SparkSession) -> None:
    w = date(2024, 1, 1)
    same_time = datetime(2024, 1, 3, 9)
    rows = [
        ("r1", "c1", "f", same_time, "a@x", 1, 0, 10, w),
        ("r1", "c9", "f", same_time, "a@x", 1, 0, 90, w),
        ("r1", "c5", "f", same_time, "a@x", 1, 0, 50, w),
    ]
    df = spark.createDataFrame(rows, schema=FILE_CHANGES_SCHEMA)
    row = build_file_week(df).first()
    assert row["last_commit_hash"] == "c9"
    assert row["loc_after_week_end"] == 90


def test_validate_file_changes_reports_and_raises(spark: SparkSession) -> None:
    w = date(2024, 1, 1)
    bad = [
        ("r1", "c1", "f", datetime(2024, 1, 2), "a@x", -1, 0, 10, w),
        ("r1", "c2", "f", datetime(2024, 1, 10), "a@x", 1, 0, 10, w),
    ]
    df = spark.createDataFrame(bad, schema=FILE_CHANGES_SCHEMA)
    stats = validate_file_changes(df, raise_on_error=False)
    assert stats["negative_lines"] == 1
    assert stats["author_outside_week"] == 1
    assert stats["invalid_rows"] >= 2

    with pytest.raises(MetricsValidationError):
        validate_file_changes(df, raise_on_error=True)


def test_read_file_changes_prunes_by_repo_and_week(
    spark: SparkSession, tmp_path: Path
) -> None:
    w1 = date(2024, 1, 1)
    w2 = date(2024, 1, 8)
    rows = [
        ("r1", "c1", "f1", datetime(2024, 1, 2), "a@x", 1, 0, 10, w1),
        ("r1", "c2", "f1", datetime(2024, 1, 9), "a@x", 1, 0, 11, w2),
        ("r2", "c3", "f2", datetime(2024, 1, 2), "a@x", 2, 0, 20, w1),
    ]
    df = (
        spark.createDataFrame(rows, schema=FILE_CHANGES_SCHEMA)
        .withColumn("year", F.year("week_start"))
    )
    root = tmp_path / "cleaned" / "file_changes"
    df.write.mode("overwrite").partitionBy(
        "repo", "year", "week_start"
    ).parquet(str(root))

    scoped = read_file_changes(
        spark, root, repo="r1", start_week=w2, end_week=w2
    )
    collected = scoped.collect()
    assert len(collected) == 1
    assert collected[0]["commit_hash"] == "c2"
    assert collected[0]["week_start"] == w2
    assert collected[0]["repo"] == "r1"

    with pytest.raises(FileNotFoundError):
        read_file_changes(spark, root, repo="missing")


def test_repo_name_validation() -> None:
    assert validate_repo_name("sqlite_sqlite") == "sqlite_sqlite"
    with pytest.raises(ValueError):
        validate_repo_name("../evil")
    with pytest.raises(ValueError):
        validate_repo_name("repo/name")

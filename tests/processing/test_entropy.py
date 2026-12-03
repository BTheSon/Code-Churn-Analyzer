"""Unit tests cho entropy chuẩn hóa và entropy contribution (FR-03, FR-04)."""

import math
from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from processing.entropy import (
    EntropyValidationError,
    attach_entropy_contrib,
    compute_entropy,
    validate_entropy,
)
from processing.spark import create_spark_session

FILE_WEEK_SCHEMA = StructType(
    [
        StructField("repo", StringType(), False),
        StructField("week_start", DateType(), False),
        StructField("file_path", StringType(), False),
        StructField("churn_abs", LongType(), True),
    ]
)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = create_spark_session(
        app_name="test-entropy",
        driver_memory="1g",
        shuffle_partitions=2,
        master="local[2]",
        local_dir=Path("data/_spark_tmp_test_entropy"),
        warehouse_dir=Path("data/_spark_warehouse_test_entropy"),
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def _rows() -> list[tuple]:
    w1 = date(2024, 1, 1)
    w2 = date(2024, 1, 8)
    w3 = date(2024, 1, 15)
    w4 = date(2024, 1, 22)
    return [
        ("r1", w1, "f1", 1),
        ("r1", w1, "f2", 1),
        ("r1", w1, "f3", 0),  # churn 0: không vào n, không vào total
        ("r1", w2, "f1", 3),
        ("r1", w2, "f2", 1),
        ("r1", w3, "f1", 5),
        ("r1", w4, "f1", 0),  # tuần chỉ có churn 0 -> n = 0
    ]


def _entropy_by_week(spark: SparkSession, salt_buckets: int = 0):
    fw = spark.createDataFrame(_rows(), schema=FILE_WEEK_SCHEMA)
    return {
        row["week_start"]: row
        for row in compute_entropy(fw, salt_buckets=salt_buckets).collect()
    }


def test_entropy_formula_and_edge_cases(spark: SparkSession) -> None:
    result = _entropy_by_week(spark)

    w1 = result[date(2024, 1, 1)]
    assert w1["n_files"] == 2
    assert w1["total_churn"] == 2
    assert w1["entropy_raw"] == pytest.approx(1.0)
    assert w1["entropy_norm"] == pytest.approx(1.0)

    w2 = result[date(2024, 1, 8)]
    expected = -(0.75 * math.log2(0.75) + 0.25 * math.log2(0.25))
    assert w2["n_files"] == 2
    assert w2["entropy_raw"] == pytest.approx(expected)
    assert w2["entropy_norm"] == pytest.approx(expected)

    w3 = result[date(2024, 1, 15)]
    assert w3["n_files"] == 1
    assert w3["entropy_raw"] == pytest.approx(0.0)
    assert w3["entropy_norm"] == pytest.approx(0.0)

    w4 = result[date(2024, 1, 22)]
    assert w4["n_files"] == 0
    assert w4["total_churn"] == 0
    assert w4["entropy_raw"] is None
    assert w4["entropy_norm"] is None


def test_entropy_contribution_sums_to_raw(spark: SparkSession) -> None:
    fw = spark.createDataFrame(_rows(), schema=FILE_WEEK_SCHEMA)
    entropy = compute_entropy(fw)
    contrib = attach_entropy_contrib(fw, entropy)

    by_key = {
        (row["week_start"], row["file_path"]): row
        for row in contrib.collect()
    }
    assert by_key[(date(2024, 1, 1), "f1")]["entropy_contrib"] == pytest.approx(0.5)
    assert by_key[(date(2024, 1, 1), "f2")]["entropy_contrib"] == pytest.approx(0.5)
    assert by_key[(date(2024, 1, 1), "f3")]["entropy_contrib"] is None
    assert by_key[(date(2024, 1, 15), "f1")]["entropy_contrib"] == pytest.approx(0.0)
    assert by_key[(date(2024, 1, 22), "f1")]["entropy_contrib"] is None

    summed = {
        row["week_start"]: row["total"]
        for row in contrib.groupBy("week_start")
        .agg(F.sum("entropy_contrib").alias("total"))
        .collect()
    }
    raw = {row["week_start"]: row["entropy_raw"] for row in entropy.collect()}
    for week, total in summed.items():
        if raw[week] is None:
            assert total is None
        else:
            assert total == pytest.approx(raw[week], abs=1e-9)


def test_salted_entropy_matches_unsalted(spark: SparkSession) -> None:
    fw = spark.createDataFrame(_rows(), schema=FILE_WEEK_SCHEMA)
    plain = {
        row["week_start"]: row
        for row in compute_entropy(fw, salt_buckets=0).collect()
    }
    salted = {
        row["week_start"]: row
        for row in compute_entropy(fw, salt_buckets=3).collect()
    }
    assert set(plain) == set(salted)
    for week in plain:
        assert plain[week]["n_files"] == salted[week]["n_files"]
        assert plain[week]["total_churn"] == salted[week]["total_churn"]
        if plain[week]["entropy_norm"] is None:
            assert salted[week]["entropy_norm"] is None
        else:
            assert salted[week]["entropy_norm"] == pytest.approx(
                plain[week]["entropy_norm"], abs=1e-12
            )


def test_validate_entropy_rejects_out_of_range(spark: SparkSession) -> None:
    schema = StructType(
        [
            StructField("repo", StringType(), False),
            StructField("week_start", DateType(), False),
            StructField("n_files", LongType(), False),
            StructField("total_churn", LongType(), False),
            StructField("entropy_raw", DoubleType(), True),
            StructField("entropy_norm", DoubleType(), True),
        ]
    )
    bad = spark.createDataFrame(
        [("r1", date(2024, 1, 1), 2, 10, 1.5, 1.5)], schema=schema
    )
    with pytest.raises(EntropyValidationError):
        validate_entropy(bad)

    good = spark.createDataFrame(
        [("r1", date(2024, 1, 1), 2, 10, 1.0, 1.0)], schema=schema
    )
    stats = validate_entropy(good)
    assert stats["entropy_rows"] == 1
    assert stats["bad_values"] == 0

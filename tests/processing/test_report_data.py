"""Unit tests cho phân loại C_rel và tổng hợp entropy của báo cáo."""

from datetime import date
from pathlib import Path

import pandas as pd
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DateType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from processing.report_data import _bucket_column, _churn_rel_agg, _entropy_agg
from processing.spark import create_spark_session

ENTROPY_SCHEMA = StructType(
    [
        StructField("repo", StringType(), False),
        StructField("week_start", DateType(), False),
        StructField("n_files", LongType(), False),
        StructField("total_churn", LongType(), False),
        StructField("entropy_raw", DoubleType(), True),
        StructField("entropy_norm", DoubleType(), True),
    ]
)

FILE_WEEK_SCHEMA = StructType(
    [
        StructField("repo", StringType(), False),
        StructField("churn_rel", DoubleType(), True),
    ]
)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = create_spark_session(
        app_name="test-report-data",
        driver_memory="1g",
        shuffle_partitions=2,
        master="local[2]",
        local_dir=Path("data/_spark_tmp_test_report"),
        warehouse_dir=Path("data/_spark_warehouse_test_report"),
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_bucket_boundaries(spark: SparkSession) -> None:
    values = [
        None,
        0.0,
        0.0499,
        0.05,
        0.1,
        0.25,
        0.5,
        1.0,
        2.0,
        5.0,
        10.0,
    ]
    df = spark.createDataFrame(
        [("r", value) for value in values], FILE_WEEK_SCHEMA
    )
    rows = (
        df.select(_bucket_column().alias("bucket"))
        .groupBy("bucket")
        .count()
        .collect()
    )
    buckets = {row["bucket"] for row in rows}
    assert buckets == {
        "null",
        "[0,0.05)",
        "[0.05,0.1)",
        "[0.1,0.25)",
        "[0.25,0.5)",
        "[0.5,1)",
        "[1,2)",
        "[2,5)",
        "[5,10)",
        ">=10",
    }


def test_entropy_agg_counts_null_and_single_file_weeks(
    spark: SparkSession,
) -> None:
    w = date(2024, 1, 1)
    df = spark.createDataFrame(
        [
            ("r1", w, 0, 0, None, None),
            ("r1", w, 1, 5, 0.0, 0.0),
            ("r1", w, 3, 9, 1.2, 0.75),
        ],
        ENTROPY_SCHEMA,
    )
    stats = _entropy_agg(df).first().asDict()
    assert stats["weeks"] == 3
    assert stats["file_weeks"] == 4
    assert stats["total_churn"] == 14
    assert stats["zero_file_weeks"] == 1
    assert stats["single_file_weeks"] == 1
    assert stats["null_weeks"] == 1
    assert stats["max_entropy"] == 0.75


def test_churn_rel_agg_separates_null_from_zero(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [("r1", None), ("r1", 0.0), ("r1", 2.0), ("r1", 4.0)],
        FILE_WEEK_SCHEMA,
    )
    stats = _churn_rel_agg(df).first().asDict()
    assert stats["file_week_rows"] == 4
    assert stats["churn_rel_count"] == 3
    assert stats["churn_rel_null"] == 1
    assert stats["min_churn_rel"] == 0.0
    assert stats["max_churn_rel"] == 4.0
    assert stats["mean_churn_rel"] == 2.0

def _stats(values):
    ordered = sorted(values)
    if not ordered:
        return {
            "count": 0,
            "min": None,
            "median": None,
            "p95": None,
            "max": None,
            "max_median": None,
            "max_median_nonzero": None,
            "mean": None,
            "sum": 0,
        }
    return {
        "count": len(values),
        "min": ordered[0],
        "median": ordered[len(ordered) // 2],
        "p95": ordered[-1],
        "max": ordered[-1],
        "max_median": ordered[-1] / ordered[len(ordered) // 2],
        "max_median_nonzero": ordered[-1] / ordered[len(ordered) // 2],
        "mean": sum(values) / len(values),
        "sum": sum(values),
    }


def _run(variant, wall, output=None):
    overall = {
        "tasks": 10,
        "task_duration_ms": _stats([100, 100, 100, 500]),
        "input_records": _stats([1000, 1000, 1000, 5000]),
        "input_bytes": _stats([100, 100, 100, 500]),
        "shuffle_read_bytes": 10,
        "shuffle_write_bytes": 20,
        "memory_spill_bytes": 0,
        "disk_spill_bytes": 0,
        "gc_ms": 5,
        "stage_count": 2,
    }
    return {
        "variant": variant,
        "run": 0,
        "wall_seconds": wall,
        "config": {},
        "overall": overall,
        "output": output,
    }


def test_export_benchmark_writes_tables(tmp_path: Path) -> None:
    import json

    from processing.report_data import export_benchmark

    metrics_root = tmp_path / "metrics"
    reports_root = tmp_path / "reports"
    (metrics_root / "_meta").mkdir(parents=True)
    output = {
        "file_week": {
            "files": 100,
            "bytes": 1000,
            "rows": 5000,
            "partitions": 100,
            "rows_per_partition": _stats([50, 50, 50, 100]),
            "file_size_bytes": _stats([10, 10, 10, 20]),
        },
        "repo_week_entropy": {
            "files": 9,
            "bytes": 90,
            "rows": 900,
            "partitions": 0,
            "rows_per_partition": _stats([]),
            "file_size_bytes": _stats([10, 10, 10, 10]),
        },
    }
    payload = {
        "generated_at": "2026-12-02T00:00:00Z",
        "environment": {"pyspark": "4.2.0", "python": "3.13"},
        "dataset": {
            "rows": 1000,
            "files": 10,
            "partitions": 9,
            "min_week": "2026-01-05",
            "max_week": "2026-11-16",
            "rows_per_repo_week": _stats([10, 20, 100]),
            "by_repo": {"r1": {"rows": 130, "partitions": 3,
                               "rows_per_partition": _stats([10, 20, 100])}},
        },
        "config": {"repeats": 1, "repos": ["r1"], "driver_memory": "2g",
                   "master": "local[2]"},
        "variants": {},
        "input_distribution": _stats([10, 20, 100]),
        "runs": [
            _run("baseline", 10.0),
            _run("optimized_write", 4.0, output=output),
        ],
        "salting_gate": {"passes": False},
        "conclusion": "Không đủ bằng chứng.",
    }
    (metrics_root / "_meta" / "benchmark.json").write_text(
        json.dumps(payload), encoding="utf-8"
    )

    export_benchmark(metrics_root, reports_root)

    performance = pd.read_csv(reports_root / "performance_before_after.csv")
    assert set(performance["variant"]) == {"baseline", "optimized_write"}
    assert "file_week_files" in performance.columns
    layout = pd.read_csv(reports_root / "write_layout_before_after.csv")
    assert layout["variant"].tolist() == ["optimized_write"]
    assert layout["file_week_files"].iloc[0] == 100
    skew = pd.read_csv(reports_root / "skew_before_after.csv")
    assert {"input", "baseline", "optimized_write"}.issubset(
        set(skew["variant"])
    )
    summary = json.loads(
        (reports_root / "benchmark_summary.json").read_text(encoding="utf-8")
    )
    assert summary["conclusion"] == "Không đủ bằng chứng."

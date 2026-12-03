"""Xuất dữ liệu báo cáo từ metrics Parquet và benchmark JSON.

Sinh các file CSV/JSON trong data/reports:
- entropy_series.csv
- entropy_yearly.csv
- entropy_summary.csv
- churn_rel_summary.csv
- churn_rel_distribution.csv
- repo_summary.csv
- metrics_summary.json
- performance_before_after.csv (nếu có benchmark)
- skew_before_after.csv (nếu có benchmark)
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from processing.spark import (
    PROJECT_ROOT,
    configure_console_encoding,
    create_spark_session,
)

DEFAULT_METRICS_ROOT = PROJECT_ROOT / "data" / "metrics"
DEFAULT_REPORTS_ROOT = PROJECT_ROOT / "data" / "reports"

BUCKET_LABELS = [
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
]


def _write_csv(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(path, index=False, encoding="utf-8")


def _write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("w", encoding="utf-8", newline="\n") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
        handle.flush()
    tmp.replace(path)


def _bucket_column() -> F.Column:
    value = F.col("churn_rel")
    return (
        F.when(value.isNull(), "null")
        .when(value < 0.05, "[0,0.05)")
        .when(value < 0.1, "[0.05,0.1)")
        .when(value < 0.25, "[0.1,0.25)")
        .when(value < 0.5, "[0.25,0.5)")
        .when(value < 1.0, "[0.5,1)")
        .when(value < 2.0, "[1,2)")
        .when(value < 5.0, "[2,5)")
        .when(value < 10.0, "[5,10)")
        .otherwise(">=10")
    )


def _entropy_agg(df: DataFrame) -> DataFrame:
    quantiles = F.percentile_approx(
        "entropy_norm", [0.5, 0.95], 10000
    ).alias("quantiles")
    return df.agg(
        F.count(F.lit(1)).alias("weeks"),
        F.sum("n_files").alias("file_weeks"),
        F.sum("total_churn").alias("total_churn"),
        F.min("entropy_norm").alias("min_entropy"),
        F.max("entropy_norm").alias("max_entropy"),
        F.avg("entropy_norm").alias("mean_entropy"),
        quantiles,
        F.sum(F.when(F.col("n_files") == 0, 1).otherwise(0)).alias(
            "zero_file_weeks"
        ),
        F.sum(F.when(F.col("n_files") == 1, 1).otherwise(0)).alias(
            "single_file_weeks"
        ),
        F.sum(F.when(F.col("entropy_norm").isNull(), 1).otherwise(0)).alias(
            "null_weeks"
        ),
    ).select(
        "weeks",
        "file_weeks",
        "total_churn",
        "min_entropy",
        "max_entropy",
        "mean_entropy",
        F.element_at("quantiles", 1).alias("p50_entropy"),
        F.element_at("quantiles", 2).alias("p95_entropy"),
        "zero_file_weeks",
        "single_file_weeks",
        "null_weeks",
    )


def _churn_rel_agg(df: DataFrame) -> DataFrame:
    quantiles = F.percentile_approx(
        "churn_rel", [0.25, 0.5, 0.75, 0.95], 10000
    ).alias("quantiles")
    return df.agg(
        F.count(F.lit(1)).alias("file_week_rows"),
        F.count("churn_rel").alias("churn_rel_count"),
        F.sum(F.when(F.col("churn_rel").isNull(), 1).otherwise(0)).alias(
            "churn_rel_null"
        ),
        F.min("churn_rel").alias("min_churn_rel"),
        F.max("churn_rel").alias("max_churn_rel"),
        F.avg("churn_rel").alias("mean_churn_rel"),
        quantiles,
    ).select(
        "file_week_rows",
        "churn_rel_count",
        "churn_rel_null",
        "min_churn_rel",
        "max_churn_rel",
        "mean_churn_rel",
        F.element_at("quantiles", 1).alias("p25_churn_rel"),
        F.element_at("quantiles", 2).alias("p50_churn_rel"),
        F.element_at("quantiles", 3).alias("p75_churn_rel"),
        F.element_at("quantiles", 4).alias("p95_churn_rel"),
    )


def export_entropy(
    entropy: DataFrame, reports_root: Path
) -> pd.DataFrame:
    series = entropy.orderBy("repo", "week_start").toPandas()
    _write_csv(
        series[
            [
                "repo",
                "week_start",
                "n_files",
                "total_churn",
                "entropy_raw",
                "entropy_norm",
            ]
        ],
        reports_root / "entropy_series.csv",
    )

    rows: list[dict[str, Any]] = []
    for repo_row in entropy.select("repo").distinct().collect():
        repo = repo_row["repo"]
        stats = _entropy_agg(
            entropy.filter(F.col("repo") == repo)
        ).first().asDict()
        stats["repo"] = repo
        rows.append(stats)
    overall = _entropy_agg(entropy).first().asDict()
    overall["repo"] = "ALL"
    rows.append(overall)
    summary = pd.DataFrame(rows)
    _write_csv(summary, reports_root / "entropy_summary.csv")

    yearly = (
        entropy.withColumn("year", F.year("week_start"))
        .groupBy("repo", "year")
        .agg(
            F.count(F.lit(1)).alias("weeks"),
            F.avg("entropy_norm").alias("mean_entropy"),
            F.min("entropy_norm").alias("min_entropy"),
            F.max("entropy_norm").alias("max_entropy"),
            F.sum(F.when(F.col("entropy_norm").isNull(), 1).otherwise(0)).alias(
                "null_weeks"
            ),
            F.sum("total_churn").alias("total_churn"),
        )
        .orderBy("repo", "year")
        .toPandas()
    )
    _write_csv(yearly, reports_root / "entropy_yearly.csv")
    return series


def export_churn_rel(
    file_week: DataFrame, reports_root: Path
) -> None:
    rows: list[dict[str, Any]] = []
    for repo_row in file_week.select("repo").distinct().collect():
        repo = repo_row["repo"]
        stats = _churn_rel_agg(
            file_week.filter(F.col("repo") == repo)
        ).first().asDict()
        stats["repo"] = repo
        rows.append(stats)
    overall = _churn_rel_agg(file_week).first().asDict()
    overall["repo"] = "ALL"
    rows.append(overall)
    summary = pd.DataFrame(rows)
    _write_csv(summary, reports_root / "churn_rel_summary.csv")

    bucketed = file_week.select(
        "repo", _bucket_column().alias("bucket")
    )
    per_repo = (
        bucketed.groupBy("repo", "bucket")
        .count()
        .toPandas()
    )
    per_repo["repo"] = per_repo["repo"].fillna("ALL")
    overall_dist = (
        bucketed.groupBy("bucket")
        .count()
        .withColumn("repo", F.lit("ALL"))
        .toPandas()
    )
    distribution = pd.concat([per_repo, overall_dist], ignore_index=True)
    distribution["bucket"] = pd.Categorical(
        distribution["bucket"], categories=BUCKET_LABELS, ordered=True
    )
    distribution = distribution.sort_values(["repo", "bucket"])
    totals = distribution.groupby("repo")["count"].transform("sum")
    distribution["pct"] = distribution["count"] / totals
    distribution["bucket"] = distribution["bucket"].astype(str)
    _write_csv(
        distribution[["repo", "bucket", "count", "pct"]],
        reports_root / "churn_rel_distribution.csv",
    )


def export_repo_summary(
    metrics_root: Path, reports_root: Path
) -> dict[str, Any]:
    run_path = metrics_root / "_meta" / "run.json"
    if not run_path.is_file():
        return {}
    with run_path.open(encoding="utf-8") as handle:
        meta = json.load(handle)
    rows = []
    for item in meta.get("repos", []):
        entropy = item.get("entropy", {})
        rows.append(
            {
                "repo": item["repo"],
                "input_rows": item.get("input_rows"),
                "file_week_rows": item.get("file_week_rows"),
                "churn_total": item.get("churn_total"),
                "churn_rel_null": item.get("churn_rel_null"),
                "loc_zero": item.get("loc_zero"),
                "loc_negative": item.get("loc_negative"),
                "entropy_rows": entropy.get("entropy_rows"),
                "entropy_null_rows": entropy.get("null_rows"),
                "entropy_min": entropy.get("min_entropy"),
                "entropy_max": entropy.get("max_entropy"),
                "weeks": item.get("weeks"),
                "elapsed_seconds": item.get("elapsed_seconds"),
            }
        )
    _write_csv(pd.DataFrame(rows), reports_root / "repo_summary.csv")
    _write_json(reports_root / "metrics_summary.json", meta)
    return meta


def _median(values: list[float]) -> float | None:
    if not values:
        return None
    return float(pd.Series(values).median())


def _write_stats(selected: list[dict[str, Any]]) -> dict[str, Any]:
    """Gộp thống kê file Parquet đầu ra của variant ghi (nếu có)."""
    outputs = [
        run["output"]
        for run in selected
        if run.get("output") and "file_week" in run["output"]
    ]
    if not outputs:
        return {}
    file_week = [item["file_week"] for item in outputs]
    entropy = [item["repo_week_entropy"] for item in outputs]
    rows_per_partition = [
        item["rows_per_partition"] for item in file_week
    ]
    file_sizes = [item["file_size_bytes"] for item in file_week]
    return {
        "file_week_files": _median([item["files"] for item in file_week]),
        "file_week_bytes": _median([item["bytes"] for item in file_week]),
        "file_week_rows": _median([item["rows"] for item in file_week]),
        "file_week_partitions": _median(
            [item["partitions"] for item in file_week]
        ),
        "rows_per_partition_median": _median(
            [item["median"] for item in rows_per_partition]
        ),
        "rows_per_partition_p95": _median(
            [item["p95"] for item in rows_per_partition]
        ),
        "rows_per_partition_max": _median(
            [item["max"] for item in rows_per_partition]
        ),
        "file_size_median_bytes": _median(
            [item["median"] for item in file_sizes]
        ),
        "file_size_p95_bytes": _median(
            [item["p95"] for item in file_sizes]
        ),
        "file_size_max_bytes": _median(
            [item["max"] for item in file_sizes]
        ),
        "entropy_files": _median([item["files"] for item in entropy]),
        "entropy_bytes": _median([item["bytes"] for item in entropy]),
    }


def export_benchmark(
    metrics_root: Path, reports_root: Path
) -> None:
    candidates = [
        metrics_root / "_meta" / "benchmark.json",
        metrics_root / "_benchmark" / "_meta" / "benchmark.json",
    ]
    path = next((item for item in candidates if item.is_file()), None)
    if path is None:
        print("Bỏ qua benchmark: chưa có benchmark.json", flush=True)
        return
    with path.open(encoding="utf-8") as handle:
        benchmark = json.load(handle)

    runs = benchmark.get("runs", [])
    performance_rows = []
    skew_rows = []
    order = [
        "baseline",
        "optimized",
        "baseline_write",
        "optimized_write",
        "salted",
    ]
    present = [variant for variant in order if any(
        run["variant"] == variant for run in runs
    )]
    for variant in present:
        selected = [run for run in runs if run["variant"] == variant]
        if not selected:
            continue
        overalls = [run["overall"] for run in selected]
        wall = [run["wall_seconds"] for run in selected]
        duration = [item["task_duration_ms"] for item in overalls]
        records = [item["input_records"] for item in overalls]
        input_bytes = [item["input_bytes"] for item in overalls]
        performance_rows.append(
            {
                "variant": variant,
                "runs": len(selected),
                "wall_seconds_median": _median(wall),
                "total_tasks_median": _median(
                    [item["tasks"] for item in overalls]
                ),
                "task_duration_p50_ms": _median(
                    [item["median"] for item in duration]
                ),
                "task_duration_p95_ms": _median(
                    [item["p95"] for item in duration]
                ),
                "task_duration_max_ms": _median(
                    [item["max"] for item in duration]
                ),
                "task_duration_max_median": _median(
                    [
                        item.get("max_median")
                        for item in duration
                        if item.get("max_median") is not None
                    ]
                ),
                "task_duration_max_median_nonzero": _median(
                    [
                        item.get("max_median_nonzero")
                        for item in duration
                        if item.get("max_median_nonzero") is not None
                    ]
                ),
                "input_records_p50": _median(
                    [item["median"] for item in records]
                ),
                "input_records_p95": _median(
                    [item["p95"] for item in records]
                ),
                "input_records_max": _median(
                    [item["max"] for item in records]
                ),
                "input_records_max_median": _median(
                    [
                        item.get("max_median")
                        for item in records
                        if item.get("max_median") is not None
                    ]
                ),
                "input_records_max_median_nonzero": _median(
                    [
                        item.get("max_median_nonzero")
                        for item in records
                        if item.get("max_median_nonzero") is not None
                    ]
                ),
                "input_bytes_p50": _median(
                    [item["median"] for item in input_bytes]
                ),
                "input_bytes_p95": _median(
                    [item["p95"] for item in input_bytes]
                ),
                "input_bytes_max": _median(
                    [item["max"] for item in input_bytes]
                ),
                "input_bytes_max_median_nonzero": _median(
                    [
                        item.get("max_median_nonzero")
                        for item in input_bytes
                        if item.get("max_median_nonzero") is not None
                    ]
                ),
                "shuffle_read_bytes": _median(
                    [item["shuffle_read_bytes"] for item in overalls]
                ),
                "shuffle_write_bytes": _median(
                    [item["shuffle_write_bytes"] for item in overalls]
                ),
                "memory_spill_bytes": _median(
                    [item["memory_spill_bytes"] for item in overalls]
                ),
                "disk_spill_bytes": _median(
                    [item["disk_spill_bytes"] for item in overalls]
                ),
                "gc_ms": _median([item["gc_ms"] for item in overalls]),
                **_write_stats(selected),
            }
        )
        for label, stats_list in (
            ("task_duration_ms", duration),
            ("input_records", records),
            ("input_bytes", input_bytes),
        ):
            fields = (
                "min",
                "median",
                "p95",
                "max",
                "max_median",
                "max_median_nonzero",
            )
            median_stats = {
                field: _median(
                    [
                        stats.get(field)
                        for stats in stats_list
                        if stats.get(field) is not None
                    ]
                )
                for field in fields
            }
            skew_rows.append(
                {
                    "variant": variant,
                    "metric": label,
                    **{field: median_stats[field] for field in fields},
                }
            )

    input_distribution = benchmark.get("input_distribution", {})
    if input_distribution:
        skew_rows.insert(
            0,
            {
                "variant": "input",
                "metric": "rows_per_repo_week",
                "min": input_distribution.get("min"),
                "median": input_distribution.get("median"),
                "p95": input_distribution.get("p95"),
                "max": input_distribution.get("max"),
                "max_median": input_distribution.get("max_median"),
                "max_median_nonzero": input_distribution.get(
                    "max_median_nonzero"
                ),
            },
        )

    performance = pd.DataFrame(performance_rows)
    _write_csv(performance, reports_root / "performance_before_after.csv")
    _write_csv(pd.DataFrame(skew_rows), reports_root / "skew_before_after.csv")

    layout_columns = [
        "variant",
        "file_week_files",
        "file_week_bytes",
        "file_week_rows",
        "file_week_partitions",
        "rows_per_partition_median",
        "rows_per_partition_p95",
        "rows_per_partition_max",
        "file_size_median_bytes",
        "file_size_p95_bytes",
        "file_size_max_bytes",
        "entropy_files",
        "entropy_bytes",
    ]
    if "file_week_files" in performance.columns:
        layout = performance[layout_columns].dropna(
            subset=["file_week_files"]
        )
        _write_csv(layout, reports_root / "write_layout_before_after.csv")

    _write_json(
        reports_root / "benchmark_summary.json",
        {
            "generated_at": benchmark.get("generated_at"),
            "environment": benchmark.get("environment"),
            "dataset": benchmark.get("dataset"),
            "config": benchmark.get("config"),
            "variants": benchmark.get("variants"),
            "salting_gate": benchmark.get("salting_gate"),
            "conclusion": benchmark.get("conclusion"),
        },
    )


def main() -> None:
    configure_console_encoding()
    parser = argparse.ArgumentParser(
        description="Xuất báo cáo từ data/metrics"
    )
    parser.add_argument(
        "--metrics-root", type=Path, default=DEFAULT_METRICS_ROOT
    )
    parser.add_argument(
        "--reports-root", type=Path, default=DEFAULT_REPORTS_ROOT
    )
    parser.add_argument("--driver-memory", default="4g")
    parser.add_argument("--cores", type=int, default=0)
    parser.add_argument("--shuffle-partitions", type=int, default=8)
    args = parser.parse_args()

    args.reports_root.mkdir(parents=True, exist_ok=True)
    master = "local[*]" if args.cores <= 0 else f"local[{args.cores}]"
    spark = create_spark_session(
        app_name="churn-report-data",
        driver_memory=args.driver_memory,
        shuffle_partitions=args.shuffle_partitions,
        master=master,
    )
    try:
        file_week = spark.read.parquet(
            str(args.metrics_root / "file_week")
        )
        entropy = spark.read.parquet(
            str(args.metrics_root / "repo_week_entropy")
        )
        series = export_entropy(entropy, args.reports_root)
        print(f"entropy_series: {len(series):,} dòng", flush=True)
        export_churn_rel(file_week, args.reports_root)
        meta = export_repo_summary(args.metrics_root, args.reports_root)
        print(
            f"repo_summary: {len(meta.get('repos', []))} repo", flush=True
        )
        export_benchmark(args.metrics_root, args.reports_root)
        print(f"Đã ghi báo cáo vào {args.reports_root}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

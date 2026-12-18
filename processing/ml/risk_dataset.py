"""ML-02 — Xây dựng Risk Dataset (5 features, label [W+1, W+4], percent-rank).

Tuân thủ:
- DEC-24: kết hợp nhãn từ file_changes.is_bugfix và data/labels/commit_labels.
- DEC-25: recent_bugfix_frequency đếm DISTINCT commit_hash trong [W-4, W-1].
- DEC-26: mẫu thiếu cửa sổ tương lai 4 tuần giữ label_complete=False, label=NULL.
- DEC-27: percent_rank theo (repo, week_start) trên giá trị NOT NULL.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from storage.clickhouse.sink import ClickHouseClient, HttpClickHouseClient
from storage.clickhouse.sink.values import sql_str

from .percent_rank import RISK_FEATURE_PR_COLUMNS, RISK_FEATURES, apply_percent_rank

LOGGER = logging.getLogger("processing.ml.risk_dataset")

FEATURE_VERSION = 1
COUNT_MODES = ("distinct_commits", "file_touches")

RISK_DATASET_COLUMNS: tuple[str, ...] = (
    "repo",
    "week_start",
    "file_path",
    *RISK_FEATURES,
    "label",
    "label_complete",
    *RISK_FEATURE_PR_COLUMNS,
    "feature_version",
    "dataset_version",
    "churn_abs",
    "split",
)

_CH_METRICS_SCHEMA = StructType(
    [
        StructField("repo", StringType(), False),
        StructField("week_start", DateType(), False),
        StructField("file_path", StringType(), False),
        StructField("churn_abs", DoubleType(), False),
        StructField("churn_rel", DoubleType(), True),
        StructField("churn_count", LongType(), False),
        StructField("n_authors", LongType(), False),
        StructField("entropy_contrib", DoubleType(), True),
    ]
)

_CH_CHANGES_SCHEMA = StructType(
    [
        StructField("repo", StringType(), False),
        StructField("commit_hash", StringType(), False),
        StructField("file_path", StringType(), False),
        StructField("committed_at", TimestampType(), False),
        StructField("is_bugfix", BooleanType(), True),
    ]
)


class RiskDatasetError(RuntimeError):
    """Lỗi dữ liệu hoặc ràng buộc chống leakage khi tạo Risk Dataset."""


@dataclass(frozen=True)
class RiskDatasetConfig:
    """Cấu hình tạo dataset rủi ro (ML-02)."""

    input_source: str = "parquet"  # parquet | clickhouse
    metrics_root: Path = Path("data/metrics/file_week")
    cleaned_root: Path = Path("data/cleaned/file_changes")
    labels_root: Path | None = Path("data/labels/commit_labels")
    output_root: Path = Path("data/ml_datasets/risk")
    metadata_path: Path | None = None
    repos: tuple[str, ...] = ()
    dataset_version: str = "risk_ds_v1"
    feature_version: int = FEATURE_VERSION
    tie_policy: str = "average"
    count_mode: str = "distinct_commits"
    label_window_weeks: int = 4
    buffer_weeks: int = 4
    train_ratio: float = 0.65
    val_ratio: float = 0.15
    train_end_week: date | None = None
    val_end_week: date | None = None
    test_start_week: date | None = None
    reference_max_week: date | None = None


@dataclass(frozen=True)
class RiskDatasetResult:
    """Kết quả xây dựng dataset kèm thống kê kiểm tra."""

    output_path: Path
    dataset_version: str
    rows: int
    complete_rows: int
    incomplete_rows: int
    positive_rows: int
    positive_rate: float
    null_bugfix_rows: int
    null_feature_rows: int
    split_counts: dict[str, int]


def resolve_effective_bugfix(
    file_changes_df: DataFrame,
    commit_labels_df: DataFrame | None = None,
) -> tuple[DataFrame, int]:
    """Dedupe file_changes theo (repo, commit_hash, file_path) và ghép nhãn is_bugfix."""

    fc = file_changes_df
    if "week_start" not in fc.columns:
        time_col = "committed_at" if "committed_at" in fc.columns else "author_date"
        fc = fc.withColumn("week_start", F.to_date(F.date_trunc("week", F.col(time_col))))
    else:
        fc = fc.withColumn("week_start", F.col("week_start").cast("date"))

    if "is_bugfix" not in fc.columns:
        fc = fc.withColumn("is_bugfix", F.lit(None).cast("boolean"))

    fc = fc.select(
        F.col("repo").cast("string").alias("repo"),
        F.col("commit_hash").cast("string").alias("commit_hash"),
        F.col("file_path").cast("string").alias("file_path"),
        F.col("week_start"),
        F.col("is_bugfix").cast("boolean").alias("fc_is_bugfix"),
    ).dropDuplicates(["repo", "commit_hash", "file_path"])

    if commit_labels_df is not None:
        cl = (
            commit_labels_df.select(
                F.col("repo").cast("string").alias("repo"),
                F.col("commit_hash").cast("string").alias("commit_hash"),
                F.col("is_bugfix").cast("boolean").alias("cl_is_bugfix"),
            )
            .dropDuplicates(["repo", "commit_hash"])
        )
        joined = fc.join(cl, on=["repo", "commit_hash"], how="left")
        joined = joined.withColumn(
            "effective_is_bugfix",
            F.coalesce(F.col("fc_is_bugfix"), F.col("cl_is_bugfix")),
        )
    else:
        joined = fc.withColumn("effective_is_bugfix", F.col("fc_is_bugfix"))

    null_bugfix_rows = joined.filter(F.col("effective_is_bugfix").isNull()).count()
    if null_bugfix_rows > 0:
        LOGGER.info(
            "Có %d bản ghi file_changes có is_bugfix=NULL; không tính là bugfix theo DEC-24.",
            null_bugfix_rows,
        )

    cleaned = joined.select(
        "repo",
        "commit_hash",
        "file_path",
        "week_start",
        F.coalesce(F.col("effective_is_bugfix"), F.lit(False)).alias("is_bugfix"),
    )
    return cleaned, int(null_bugfix_rows)


def compute_recent_bugfix_frequency(
    metrics_df: DataFrame,
    resolved_changes_df: DataFrame,
    *,
    count_mode: str = "distinct_commits",
    lookback_weeks: int = 4,
) -> DataFrame:
    """Tính recent_bugfix_frequency trong cửa sổ [W - 4 tuần, W - 1 tuần] (DEC-25)."""

    if count_mode not in COUNT_MODES:
        raise ValueError(f"count_mode không hợp lệ: {count_mode!r}; phải thuộc {COUNT_MODES}")

    m = metrics_df.withColumn("week_start", F.col("week_start").cast("date"))
    bug_touches = (
        resolved_changes_df.filter(F.col("is_bugfix") == F.lit(True))
        .select(
            F.col("repo").alias("b_repo"),
            F.col("file_path").alias("b_file_path"),
            F.col("week_start").alias("b_week"),
            F.col("commit_hash").alias("b_commit"),
        )
    )

    min_days = lookback_weeks * 7
    joined = m.alias("m").join(
        bug_touches.alias("b"),
        (F.col("m.repo") == F.col("b.b_repo"))
        & (F.col("m.file_path") == F.col("b.b_file_path"))
        & (F.col("b.b_week") >= F.date_add(F.col("m.week_start"), -min_days))
        & (F.col("b.b_week") <= F.date_add(F.col("m.week_start"), -7)),
        how="left",
    )

    agg_expr = (
        F.countDistinct(F.col("b.b_commit"))
        if count_mode == "distinct_commits"
        else F.count(F.col("b.b_commit"))
    )
    grouped = (
        joined.groupBy("m.repo", "m.week_start", "m.file_path")
        .agg(agg_expr.cast("long").alias("recent_bugfix_frequency"))
    )
    return (
        m.join(grouped, on=["repo", "week_start", "file_path"], how="left")
        .withColumn(
            "recent_bugfix_frequency",
            F.coalesce(F.col("recent_bugfix_frequency"), F.lit(0).cast("long")),
        )
    )


def attach_future_bugfix_labels(
    features_df: DataFrame,
    resolved_changes_df: DataFrame,
    *,
    label_window_weeks: int = 4,
    reference_max_week: date | None = None,
) -> DataFrame:
    """Tính label trong [W+1, W+4] và cờ label_complete theo DEC-26."""

    max_days = label_window_weeks * 7
    bug_touches = (
        resolved_changes_df.filter(F.col("is_bugfix") == F.lit(True))
        .select(
            F.col("repo").alias("b_repo"),
            F.col("file_path").alias("b_file_path"),
            F.col("week_start").alias("b_week"),
            F.col("commit_hash").alias("b_commit"),
        )
    )

    if reference_max_week is not None:
        df_with_max = features_df.withColumn(
            "_max_repo_week", F.lit(reference_max_week).cast("date")
        )
    else:
        m_max = features_df.groupBy("repo").agg(F.max("week_start").alias("m_max"))
        c_max = resolved_changes_df.groupBy("repo").agg(F.max("week_start").alias("c_max"))
        repo_max = m_max.join(c_max, on="repo", how="left").select(
            "repo",
            F.greatest(F.col("m_max"), F.coalesce(F.col("c_max"), F.col("m_max"))).alias(
                "_max_repo_week"
            ),
        )
        df_with_max = features_df.join(repo_max, on="repo", how="left")

    joined = df_with_max.alias("f").join(
        bug_touches.alias("b"),
        (F.col("f.repo") == F.col("b.b_repo"))
        & (F.col("f.file_path") == F.col("b.b_file_path"))
        & (F.col("b.b_week") >= F.date_add(F.col("f.week_start"), 7))
        & (F.col("b.b_week") <= F.date_add(F.col("f.week_start"), max_days)),
        how="left",
    )

    future_agg = joined.groupBy("f.repo", "f.week_start", "f.file_path").agg(
        F.count(F.col("b.b_commit")).alias("_future_cnt")
    )
    with_future = df_with_max.join(future_agg, on=["repo", "week_start", "file_path"], how="left")

    complete_expr = F.date_add(F.col("week_start"), max_days) <= F.col("_max_repo_week")
    label_expr = (
        F.when(
            complete_expr,
            F.when(F.coalesce(F.col("_future_cnt"), F.lit(0)) > 0, F.lit(1)).otherwise(F.lit(0)),
        )
        .otherwise(F.lit(None).cast("int"))
    )

    return (
        with_future.withColumn("label_complete", complete_expr)
        .withColumn("label", label_expr)
        .drop("_max_repo_week", "_future_cnt")
    )


def assign_temporal_split(
    df: DataFrame,
    config: RiskDatasetConfig,
) -> DataFrame:
    """Gắn cột split ('train' | 'validation' | 'test' | 'incomplete') có kiểm tra buffer 4 tuần."""

    complete_weeks = sorted(
        row["week_start"]
        for row in df.filter(F.col("label_complete") == F.lit(True))
        .select("week_start")
        .distinct()
        .collect()
    )
    if not complete_weeks:
        raise RiskDatasetError("Không có tuần nào đủ cửa sổ tương lai (label_complete=True)")

    buffer_days = config.buffer_weeks * 7

    if config.train_end_week is not None:
        train_end = config.train_end_week
        val_end = config.val_end_week
        if config.test_start_week is not None:
            test_start = config.test_start_week
        elif val_end is not None:
            test_start = val_end + timedelta(days=buffer_days)
        else:
            test_start = train_end + timedelta(days=buffer_days)

        if val_end is not None:
            val_start = train_end + timedelta(days=buffer_days)
            if val_start > val_end:
                raise RiskDatasetError(
                    f"Khoảng validation rỗng/vi phạm buffer: train_end={train_end}, val_end={val_end}"
                )
            if test_start < val_end + timedelta(days=buffer_days):
                raise RiskDatasetError(
                    f"Vi phạm buffer {config.buffer_weeks} tuần giữa validation và test"
                )
        else:
            val_start = None
            if test_start < train_end + timedelta(days=buffer_days):
                raise RiskDatasetError(
                    f"Vi phạm buffer {config.buffer_weeks} tuần giữa train và test"
                )
    else:
        n_weeks = len(complete_weeks)
        train_idx = max(0, int(n_weeks * config.train_ratio) - 1)
        train_end = complete_weeks[train_idx]
        min_test_allowed = train_end + timedelta(days=buffer_days)

        eligible_after_train = [w for w in complete_weeks if w >= min_test_allowed]
        if not eligible_after_train:
            raise RiskDatasetError(
                f"Không đủ tuần sau buffer {config.buffer_weeks} tuần để tạo tập test"
            )

        if config.val_ratio > 0 and len(eligible_after_train) >= 3:
            val_idx = max(0, int(len(eligible_after_train) * 0.4) - 1)
            val_start = eligible_after_train[0]
            val_end = eligible_after_train[val_idx]
            min_test_after_val = val_end + timedelta(days=buffer_days)
            after_val = [w for w in eligible_after_train if w >= min_test_after_val]
            if after_val:
                test_start = after_val[0]
            else:
                val_start = None
                val_end = None
                test_start = eligible_after_train[0]
        else:
            val_start = None
            val_end = None
            test_start = eligible_after_train[0]

    if val_start is not None and val_end is not None:
        split_expr = (
            F.when(F.col("label_complete") == F.lit(False), F.lit("incomplete"))
            .when(F.col("week_start") <= F.lit(train_end), F.lit("train"))
            .when(
                (F.col("week_start") >= F.lit(val_start)) & (F.col("week_start") <= F.lit(val_end)),
                F.lit("validation"),
            )
            .when(F.col("week_start") >= F.lit(test_start), F.lit("test"))
            .otherwise(F.lit("buffer"))
        )
    else:
        split_expr = (
            F.when(F.col("label_complete") == F.lit(False), F.lit("incomplete"))
            .when(F.col("week_start") <= F.lit(train_end), F.lit("train"))
            .when(F.col("week_start") >= F.lit(test_start), F.lit("test"))
            .otherwise(F.lit("buffer"))
        )

    out = df.withColumn("split", split_expr)
    train_cnt = out.filter(F.col("split") == "train").limit(1).count()
    test_cnt = out.filter(F.col("split") == "test").limit(1).count()
    if train_cnt == 0 or test_cnt == 0:
        raise RiskDatasetError(
            f"Temporal split rỗng (train_non_empty={train_cnt > 0}, test_non_empty={test_cnt > 0})"
        )
    return out


def build_risk_dataset_dataframe(
    metrics_df: DataFrame,
    file_changes_df: DataFrame,
    config: RiskDatasetConfig,
    *,
    commit_labels_df: DataFrame | None = None,
) -> tuple[DataFrame, dict[str, int]]:
    """Dựng toàn bộ Risk Dataset DataFrame từ metrics + file_changes + commit_labels."""

    required_metrics = {"repo", "week_start", "file_path", "churn_rel", "churn_count", "n_authors", "entropy_contrib"}
    missing = sorted(required_metrics - set(metrics_df.columns))
    if missing:
        raise RiskDatasetError(f"file_week_metrics thiếu cột bắt buộc: {missing}")

    if "churn_abs" not in metrics_df.columns:
        metrics_df = metrics_df.withColumn("churn_abs", F.lit(None).cast("double"))

    resolved_changes, null_bugfix_rows = resolve_effective_bugfix(
        file_changes_df, commit_labels_df
    )
    with_freq = compute_recent_bugfix_frequency(
        metrics_df,
        resolved_changes,
        count_mode=config.count_mode,
        lookback_weeks=4,
    )
    with_labels = attach_future_bugfix_labels(
        with_freq,
        resolved_changes,
        label_window_weeks=config.label_window_weeks,
        reference_max_week=config.reference_max_week,
    )
    with_pr = apply_percent_rank(
        with_labels,
        feature_cols=RISK_FEATURES,
        group_cols=("repo", "week_start"),
        tie_policy=config.tie_policy,
    )
    with_split = assign_temporal_split(with_pr, config)

    final_df = (
        with_split.withColumn("feature_version", F.lit(config.feature_version).cast("int"))
        .withColumn("dataset_version", F.lit(config.dataset_version))
        .select(*RISK_DATASET_COLUMNS)
    )
    return final_df, {"null_bugfix_rows": null_bugfix_rows}


def run_risk_dataset_job(
    spark: SparkSession,
    config: RiskDatasetConfig,
    *,
    client_factory: Callable[[], ClickHouseClient] | None = None,
) -> RiskDatasetResult:
    """Đọc nguồn, tạo dataset ML-02, ghi Parquet và metadata JSON."""

    if config.input_source not in ("parquet", "clickhouse"):
        raise RiskDatasetError(f"input_source không hợp lệ: {config.input_source!r}")

    if config.input_source == "clickhouse":
        client = (client_factory or HttpClickHouseClient.from_env)()
        metrics_df, changes_df = _read_inputs_from_clickhouse(spark, client, config)
    else:
        metrics_df, changes_df = _read_inputs_from_parquet(spark, config)

    labels_df: DataFrame | None = None
    if config.labels_root is not None and config.labels_root.is_dir():
        labels_df = spark.read.parquet(config.labels_root.as_posix())
        if config.repos:
            labels_df = labels_df.filter(F.col("repo").isin(list(config.repos)))

    dataset_df, stats = build_risk_dataset_dataframe(
        metrics_df,
        changes_df,
        config,
        commit_labels_df=labels_df,
    )

    output_dir = config.output_root / config.dataset_version
    output_dir.parent.mkdir(parents=True, exist_ok=True)
    (
        dataset_df.write.mode("overwrite")
        .partitionBy("repo")
        .parquet(output_dir.as_posix())
    )

    saved_df = spark.read.parquet(output_dir.as_posix())
    total_rows = saved_df.count()
    complete_rows = saved_df.filter(F.col("label_complete") == F.lit(True)).count()
    incomplete_rows = total_rows - complete_rows
    positive_rows = saved_df.filter(F.col("label") == F.lit(1)).count()
    positive_rate = (positive_rows / complete_rows) if complete_rows > 0 else 0.0

    null_cond = None
    for col_name in RISK_FEATURE_PR_COLUMNS:
        cond = F.col(col_name).isNull()
        null_cond = cond if null_cond is None else (null_cond | cond)
    null_feature_rows = saved_df.filter(null_cond).count() if null_cond is not None else 0

    split_counts = {
        str(r["split"]): int(r["count"])
        for r in saved_df.groupBy("split").count().collect()
    }

    meta_payload = {
        "dataset_version": config.dataset_version,
        "feature_version": config.feature_version,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "output_path": str(output_dir),
        "rows": total_rows,
        "complete_rows": complete_rows,
        "incomplete_rows": incomplete_rows,
        "positive_rows": positive_rows,
        "positive_rate": positive_rate,
        "null_bugfix_rows": stats["null_bugfix_rows"],
        "null_feature_rows": null_feature_rows,
        "split_counts": split_counts,
        "percent_rank_policy": config.tie_policy,
        "count_mode": config.count_mode,
        "label_window_weeks": config.label_window_weeks,
        "buffer_weeks": config.buffer_weeks,
    }
    meta_dest = config.metadata_path or (
        config.output_root / f"{config.dataset_version}_metadata.json"
    )
    meta_dest.parent.mkdir(parents=True, exist_ok=True)
    meta_dest.write_text(json.dumps(meta_payload, ensure_ascii=False, indent=2), encoding="utf-8")

    return RiskDatasetResult(
        output_path=output_dir,
        dataset_version=config.dataset_version,
        rows=total_rows,
        complete_rows=complete_rows,
        incomplete_rows=incomplete_rows,
        positive_rows=positive_rows,
        positive_rate=positive_rate,
        null_bugfix_rows=stats["null_bugfix_rows"],
        null_feature_rows=null_feature_rows,
        split_counts=split_counts,
    )


def _read_inputs_from_parquet(
    spark: SparkSession, config: RiskDatasetConfig
) -> tuple[DataFrame, DataFrame]:
    if not config.metrics_root.is_dir():
        raise RiskDatasetError(f"Không tìm thấy file_week metrics Parquet: {config.metrics_root}")
    if not config.cleaned_root.is_dir():
        raise RiskDatasetError(f"Không tìm thấy cleaned file_changes Parquet: {config.cleaned_root}")

    metrics_df = spark.read.parquet(config.metrics_root.as_posix())
    changes_df = spark.read.parquet(config.cleaned_root.as_posix())
    if config.repos:
        metrics_df = metrics_df.filter(F.col("repo").isin(list(config.repos)))
        changes_df = changes_df.filter(F.col("repo").isin(list(config.repos)))
    return metrics_df, changes_df


def _read_inputs_from_clickhouse(
    spark: SparkSession, client: ClickHouseClient, config: RiskDatasetConfig
) -> tuple[DataFrame, DataFrame]:
    where = ""
    if config.repos:
        repo_list = ", ".join(sql_str(r) for r in config.repos)
        where = f" WHERE repo IN ({repo_list})"

    m_rows = client.query(
        "SELECT repo, week_start, file_path, churn_abs, churn_rel, "
        "churn_count, n_authors, entropy_contrib "
        f"FROM file_week_metrics FINAL{where}"
    )
    c_rows = client.query(
        "SELECT repo, commit_hash, file_path, committed_at, is_bugfix "
        f"FROM file_changes FINAL{where}"
    )

    parsed_m = [
        {
            "repo": str(r["repo"]),
            "week_start": date.fromisoformat(str(r["week_start"])[:10]),
            "file_path": str(r["file_path"]),
            "churn_abs": float(r["churn_abs"]),
            "churn_rel": float(r["churn_rel"]) if r.get("churn_rel") is not None else None,
            "churn_count": int(r["churn_count"]),
            "n_authors": int(r["n_authors"]),
            "entropy_contrib": (
                float(r["entropy_contrib"]) if r.get("entropy_contrib") is not None else None
            ),
        }
        for r in m_rows
    ]
    parsed_c = [
        {
            "repo": str(r["repo"]),
            "commit_hash": str(r["commit_hash"]),
            "file_path": str(r["file_path"]),
            "committed_at": datetime.fromisoformat(
                str(r["committed_at"]).strip().replace("Z", "+00:00")
            ).replace(tzinfo=None),
            "is_bugfix": bool(r["is_bugfix"]) if r.get("is_bugfix") is not None else None,
        }
        for r in c_rows
    ]
    return (
        spark.createDataFrame(parsed_m, schema=_CH_METRICS_SCHEMA),
        spark.createDataFrame(parsed_c, schema=_CH_CHANGES_SCHEMA),
    )

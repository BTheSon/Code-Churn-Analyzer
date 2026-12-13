"""ML-04 — Suy luận và chấm điểm rủi ro (file_week_risk).

Tuân thủ:
- DEC-19: load artifact từ ModelArtifactStore; không train lại.
- DEC-24: ghép is_bugfix từ file_changes và data/labels/commit_labels.
- DEC-25: tính recent_bugfix_frequency trên cửa sổ lookback [W-4, W-1] (lùi đọc từ start_week - 28d).
- DEC-27: dùng cùng apply_percent_rank theo (repo, week_start) và skip dòng thiếu *_pr.
- DEC-28: ghi file_week_risk qua ClickHouseSink mode replace_scope (scope: (repo, week_start))
  và/hoặc Parquet tương thích tools/ch_sync (--dataset risk).
"""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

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

from storage.clickhouse.sink import ClickHouseClient, ClickHouseSink, HttpClickHouseClient
from storage.clickhouse.sink.values import sql_str

from .artifact_store import ArtifactError, FilesystemModelArtifactStore, ModelArtifactStore
from .percent_rank import RISK_FEATURE_PR_COLUMNS, RISK_FEATURES, apply_percent_rank
from .risk_dataset import compute_recent_bugfix_frequency, resolve_effective_bugfix

LOGGER = logging.getLogger("processing.ml.risk_inference")

MODEL_TYPE = "risk_logistic"
EXPECTED_FEATURE_VERSION = 1

FILE_WEEK_RISK_COLUMNS: tuple[str, ...] = (
    "repo",
    "week_start",
    "file_path",
    "risk_score",
    "model_version",
    "updated_at",
)

_CH_METRICS_SCHEMA = StructType(
    [
        StructField("repo", StringType(), False),
        StructField("week_start", DateType(), False),
        StructField("file_path", StringType(), False),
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


class RiskInferenceError(RuntimeError):
    """Lỗi tải artifact, chuẩn bị feature hoặc ghi điểm rủi ro ML-04."""


@dataclass(frozen=True)
class RiskInferenceConfig:
    """Cấu hình chạy suy luận rủi ro ML-04."""

    input_source: str = "clickhouse"  # clickhouse | parquet
    metrics_root: Path = Path("data/metrics/file_week")
    cleaned_root: Path = Path("data/cleaned/file_changes")
    labels_root: Path | None = Path("data/labels/commit_labels")
    models_root: Path = Path("data/models")
    model_version: str = "latest"
    expected_feature_version: int = EXPECTED_FEATURE_VERSION
    repos: tuple[str, ...] = ()
    start_week: date | None = None
    end_week: date | None = None
    write_clickhouse: bool = True
    output_parquet_root: Path | None = None
    metadata_path: Path | None = None
    source_version: str | None = None
    force: bool = False


@dataclass(frozen=True)
class RiskInferenceResult:
    """Kết quả sau một lần chạy chấm điểm ML-04."""

    model_version: str
    repos: tuple[str, ...]
    weeks_count: int
    scored_rows: int
    skipped_null_feature_rows: int
    batch_id: str | None
    skipped_sink: bool = False


def _validate_week_bounds(start_week: date | None, end_week: date | None) -> None:
    if start_week is not None and start_week.weekday() != 0:
        raise RiskInferenceError(f"start_week phải là thứ Hai, nhận {start_week.isoformat()}")
    if end_week is not None and end_week.weekday() != 0:
        raise RiskInferenceError(f"end_week phải là thứ Hai, nhận {end_week.isoformat()}")
    if start_week is not None and end_week is not None and start_week > end_week:
        raise RiskInferenceError(f"start_week {start_week} > end_week {end_week}")


def _deterministic_batch_id(
    model_version: str, scope: dict[str, Any], source_version: str
) -> str:
    payload = json.dumps(
        {
            "table": "file_week_risk",
            "model_version": model_version,
            "scope": scope,
            "source_version": source_version,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()[:24]
    return f"spark:ml04:file_week_risk:{digest}"


def score_risk_dataframe(
    metrics_df: DataFrame,
    file_changes_df: DataFrame,
    *,
    coefficients: dict[str, float],
    intercept: float,
    model_version: str,
    tie_policy: str = "average",
    count_mode: str = "distinct_commits",
    commit_labels_df: DataFrame | None = None,
    updated_at: datetime | None = None,
) -> tuple[DataFrame, int, int]:
    """Chuẩn bị 5 features + percent-rank và tính risk_score bằng Spark thuần."""

    required_metrics = {"repo", "week_start", "file_path", "churn_rel", "churn_count", "n_authors", "entropy_contrib"}
    missing = sorted(required_metrics - set(metrics_df.columns))
    if missing:
        raise RiskInferenceError(f"file_week_metrics thiếu cột bắt buộc: {missing}")

    resolved_changes, null_bugfix_rows = resolve_effective_bugfix(
        file_changes_df, commit_labels_df
    )
    with_freq = compute_recent_bugfix_frequency(
        metrics_df,
        resolved_changes,
        count_mode=count_mode,
        lookback_weeks=4,
    )
    with_pr = apply_percent_rank(
        with_freq,
        feature_cols=RISK_FEATURES,
        group_cols=("repo", "week_start"),
        tie_policy=tie_policy,
    )

    non_null_cond = None
    for feat in RISK_FEATURE_PR_COLUMNS:
        cond = F.col(feat).isNotNull()
        non_null_cond = cond if non_null_cond is None else (non_null_cond & cond)
    assert non_null_cond is not None

    total_rows = with_pr.count()
    valid_df = with_pr.filter(non_null_cond)
    valid_count = valid_df.count()
    skipped_null = total_rows - valid_count
    if skipped_null > 0:
        LOGGER.info(
            "Bỏ qua %d dòng thiếu feature bắt buộc (*_pr IS NULL) khi score theo DEC-27.",
            skipped_null,
        )

    z_expr = F.lit(float(intercept))
    for col_name in RISK_FEATURE_PR_COLUMNS:
        if col_name not in coefficients:
            raise RiskInferenceError(f"Artifact thiếu hệ số cho feature {col_name!r}")
        z_expr = z_expr + F.lit(float(coefficients[col_name])) * F.col(col_name)

    risk_expr = F.when(z_expr >= 0, F.lit(1.0) / (F.lit(1.0) + F.exp(-z_expr))).otherwise(
        F.exp(z_expr) / (F.lit(1.0) + F.exp(z_expr))
    )

    ts = (updated_at or datetime.now(timezone.utc)).astimezone(timezone.utc).replace(tzinfo=None)
    scored_df = (
        valid_df.withColumn("risk_score", risk_expr)
        .withColumn("model_version", F.lit(model_version))
        .withColumn("updated_at", F.lit(ts).cast("timestamp"))
        .select(*FILE_WEEK_RISK_COLUMNS)
    )
    return scored_df, int(skipped_null), int(null_bugfix_rows)


def run_risk_inference_job(
    spark: SparkSession,
    config: RiskInferenceConfig,
    *,
    store: ModelArtifactStore | None = None,
    client_factory: Callable[[], ClickHouseClient] | None = None,
) -> RiskInferenceResult:
    """Load artifact ML-03, chấm điểm theo scope và ghi sink/Parquet."""

    _validate_week_bounds(config.start_week, config.end_week)
    if config.input_source not in ("clickhouse", "parquet"):
        raise RiskInferenceError(f"input_source không hợp lệ: {config.input_source!r}")

    artifact_store = store or FilesystemModelArtifactStore(config.models_root)
    try:
        saved = artifact_store.load(MODEL_TYPE, config.model_version)
    except ArtifactError as exc:
        raise RiskInferenceError(f"Không thể load artifact ML-03: {exc}") from exc

    if saved.metadata.feature_version != config.expected_feature_version:
        raise RiskInferenceError(
            f"feature_version không khớp: mong đợi {config.expected_feature_version}, "
            f"artifact có {saved.metadata.feature_version}"
        )
    if tuple(saved.metadata.features) != RISK_FEATURE_PR_COLUMNS:
        raise RiskInferenceError(
            f"Danh sách features của artifact không khớp contract: {saved.metadata.features}"
        )

    payload = saved.payload
    coefficients = {str(k): float(v) for k, v in dict(payload["coefficients"]).items()}
    intercept = float(payload["intercept"])
    tie_policy = str(payload.get("percent_rank_policy", "average"))
    count_mode = str(payload.get("count_mode", "distinct_commits"))
    model_version = saved.metadata.model_version

    client: ClickHouseClient | None = None
    if config.input_source == "clickhouse" or config.write_clickhouse:
        client = (client_factory or HttpClickHouseClient.from_env)()

    if config.input_source == "clickhouse":
        assert client is not None
        metrics_df, changes_df = _read_from_clickhouse(spark, client, config)
    else:
        metrics_df, changes_df = _read_from_parquet(spark, config)

    labels_df: DataFrame | None = None
    if config.labels_root is not None and config.labels_root.is_dir():
        labels_df = spark.read.parquet(config.labels_root.as_posix())
        if config.repos:
            labels_df = labels_df.filter(F.col("repo").isin(list(config.repos)))

    weeks_rows = metrics_df.select("repo", "week_start").distinct().collect()
    weeks_scope = [
        {"repo": str(r["repo"]), "week_start": r["week_start"].isoformat()}
        for r in sorted(weeks_rows, key=lambda x: (str(x["repo"]), x["week_start"]))
    ]
    repos_found = tuple(sorted({item["repo"] for item in weeks_scope}))

    if not weeks_scope:
        return RiskInferenceResult(
            model_version=model_version,
            repos=config.repos,
            weeks_count=0,
            scored_rows=0,
            skipped_null_feature_rows=0,
            batch_id=None,
            skipped_sink=False,
        )

    now = datetime.now(timezone.utc)
    scored_df, skipped_null, null_bugfix = score_risk_dataframe(
        metrics_df,
        changes_df,
        coefficients=coefficients,
        intercept=intercept,
        model_version=model_version,
        tie_policy=tie_policy,
        count_mode=count_mode,
        commit_labels_df=labels_df,
        updated_at=now,
    )
    scored_count = scored_df.count()
    version = config.source_version or now.isoformat()

    batch_id: str | None = None
    skipped_sink = False
    if config.write_clickhouse:
        assert client is not None
        sink = ClickHouseSink(client)
        sink.ensure_schema()
        scope = {"weeks": weeks_scope}
        batch_id = _deterministic_batch_id(model_version, scope, version)
        handle = sink.begin_batch(
            batch_id=batch_id,
            source="spark_stream",
            source_version=version,
            scope=scope,
            mode="replace_scope",
            target_table="file_week_risk",
            force=config.force,
        )
        if handle.skipped:
            skipped_sink = True
        else:
            sink.replace_table_scope(handle, "file_week_risk", scored_df)
            sink.commit_batch(handle)

    if config.output_parquet_root is not None:
        dest = config.output_parquet_root / "file_week_risk"
        (
            scored_df.write.mode("overwrite")
            .partitionBy("repo", "week_start")
            .parquet(dest.as_posix())
        )

    if config.metadata_path is not None:
        config.metadata_path.parent.mkdir(parents=True, exist_ok=True)
        config.metadata_path.write_text(
            json.dumps(
                {
                    "model_version": model_version,
                    "source_version": version,
                    "repos": list(repos_found),
                    "weeks_count": len(weeks_scope),
                    "scored_rows": scored_count,
                    "skipped_null_feature_rows": skipped_null,
                    "null_bugfix_rows": null_bugfix,
                    "tie_policy": tie_policy,
                    "count_mode": count_mode,
                    "batch_id": batch_id,
                    "skipped_sink": skipped_sink,
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )

    return RiskInferenceResult(
        model_version=model_version,
        repos=repos_found,
        weeks_count=len(weeks_scope),
        scored_rows=scored_count,
        skipped_null_feature_rows=skipped_null,
        batch_id=batch_id,
        skipped_sink=skipped_sink,
    )


def _read_from_clickhouse(
    spark: SparkSession, client: ClickHouseClient, config: RiskInferenceConfig
) -> tuple[DataFrame, DataFrame]:
    m_where: list[str] = []
    c_where: list[str] = []
    if config.repos:
        repo_list = ", ".join(sql_str(r) for r in config.repos)
        m_where.append(f"repo IN ({repo_list})")
        c_where.append(f"repo IN ({repo_list})")
    if config.start_week is not None:
        m_where.append(f"week_start >= {sql_str(config.start_week.isoformat())}")
        # Lookback 4 tuần [W-28d, W-7d] cho recent_bugfix_frequency
        lookback_start = config.start_week - timedelta(days=28)
        c_where.append(f"committed_at >= {sql_str(lookback_start.isoformat() + ' 00:00:00')}")
    if config.end_week is not None:
        m_where.append(f"week_start <= {sql_str(config.end_week.isoformat())}")
        # Chỉ cần đến hết tuần trước end_week (end_week 00:00:00 exclusive)
        c_where.append(f"committed_at < {sql_str(config.end_week.isoformat() + ' 00:00:00')}")

    m_sql_where = (" WHERE " + " AND ".join(m_where)) if m_where else ""
    c_sql_where = (" WHERE " + " AND ".join(c_where)) if c_where else ""

    m_rows = client.query(
        "SELECT repo, week_start, file_path, churn_rel, churn_count, n_authors, entropy_contrib "
        f"FROM file_week_metrics FINAL{m_sql_where}"
    )
    c_rows = client.query(
        "SELECT repo, commit_hash, file_path, committed_at, is_bugfix "
        f"FROM file_changes FINAL{c_sql_where}"
    )

    parsed_m = [
        {
            "repo": str(r["repo"]),
            "week_start": date.fromisoformat(str(r["week_start"])[:10]),
            "file_path": str(r["file_path"]),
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


def _read_from_parquet(
    spark: SparkSession, config: RiskInferenceConfig
) -> tuple[DataFrame, DataFrame]:
    if not config.metrics_root.is_dir():
        raise RiskInferenceError(f"Không tìm thấy metrics Parquet: {config.metrics_root}")
    if not config.cleaned_root.is_dir():
        raise RiskInferenceError(f"Không tìm thấy cleaned file_changes Parquet: {config.cleaned_root}")

    metrics_df = spark.read.parquet(config.metrics_root.as_posix()).withColumn(
        "week_start", F.col("week_start").cast("date")
    )
    changes_df = spark.read.parquet(config.cleaned_root.as_posix())

    if config.repos:
        metrics_df = metrics_df.filter(F.col("repo").isin(list(config.repos)))
        changes_df = changes_df.filter(F.col("repo").isin(list(config.repos)))

    if config.start_week is not None:
        metrics_df = metrics_df.filter(F.col("week_start") >= F.lit(config.start_week))
        lookback_start = config.start_week - timedelta(days=28)
        time_col = "committed_at" if "committed_at" in changes_df.columns else "author_date"
        changes_df = changes_df.filter(
            F.to_date(F.col(time_col)) >= F.lit(lookback_start)
        )
    if config.end_week is not None:
        metrics_df = metrics_df.filter(F.col("week_start") <= F.lit(config.end_week))
        time_col = "committed_at" if "committed_at" in changes_df.columns else "author_date"
        changes_df = changes_df.filter(
            F.to_date(F.col(time_col)) < F.lit(config.end_week)
        )

    return metrics_df, changes_df

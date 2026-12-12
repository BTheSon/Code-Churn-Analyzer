"""Điều phối MET-01: đọc file_changes (ClickHouse hoặc Parquet) → metrics + entropy → ClickHouse sink."""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from processing.entropy import (
    ENTROPY_COLUMNS,
    attach_entropy_contrib,
    compute_entropy,
    validate_entropy,
)
from processing.metrics import (
    FILE_CHANGE_COLUMNS,
    assert_unique_file_week,
    attach_delete_ratio,
    build_file_week,
    collect_delete_ratio_quality,
    collect_file_week_quality,
    deduplicate_file_changes,
    list_cleaned_repos,
    read_file_changes,
    validate_file_changes,
)
from storage.clickhouse.sink import ClickHouseClient, ClickHouseSink, HttpClickHouseClient
from storage.clickhouse.sink.values import sql_str

LOGGER = logging.getLogger("processing.metrics_job")

# Schema đọc từ ClickHouse file_changes FINAL; committed_at map sang author_date.
_CH_INPUT_SCHEMA = StructType(
    [
        StructField("repo", StringType(), False),
        StructField("commit_hash", StringType(), False),
        StructField("file_path", StringType(), False),
        StructField("author_date", TimestampType(), False),
        StructField("author_email", StringType(), False),
        StructField("added_lines", LongType(), True),
        StructField("deleted_lines", LongType(), True),
        StructField("loc_after", LongType(), True),
    ]
)

CH_FILE_WEEK_COLUMNS = (
    "repo",
    "week_start",
    "file_path",
    "churn_abs",
    "churn_rel",
    "delete_ratio",
    "churn_count",
    "n_authors",
    "entropy_contrib",
    "updated_at",
)


@dataclass(frozen=True)
class MetricsJobConfig:
    """Cấu hình chạy MET-01 (batch/scoped)."""

    input_source: str = "clickhouse"  # clickhouse | parquet
    cleaned_root: Path = Path("data/cleaned/file_changes")
    repos: tuple[str, ...] = ()
    start_week: date | None = None
    end_week: date | None = None
    salt_buckets: int = 0
    write_clickhouse: bool = True
    output_parquet_root: Path | None = None
    metadata_path: Path | None = None
    source_version: str | None = None
    force: bool = False


@dataclass(frozen=True)
class MetricsRunResult:
    """Kết quả + quality metadata sau một lần chạy MET-01."""

    repos: tuple[str, ...]
    weeks_count: int
    file_week_rows: int
    entropy_rows: int
    quality: dict[str, Any]
    batch_ids: dict[str, str]
    skipped_tables: tuple[str, ...] = ()


def run_metrics_job(
    spark: SparkSession,
    config: MetricsJobConfig,
    *,
    client_factory: Callable[[], ClickHouseClient] | None = None,
) -> MetricsRunResult:
    """Đọc file_changes theo scope, tính metrics/entropy và ghi sink."""

    _validate_week_bounds(config.start_week, config.end_week)
    if config.input_source not in ("clickhouse", "parquet"):
        raise ValueError(f"input_source không hợp lệ: {config.input_source!r}")

    client: ClickHouseClient | None = None
    if config.input_source == "clickhouse" or config.write_clickhouse:
        client = (client_factory or HttpClickHouseClient.from_env)()

    if config.input_source == "clickhouse":
        assert client is not None
        raw_df = _read_from_clickhouse(spark, client, config)
    else:
        raw_df = _read_from_parquet(spark, config)

    dedup_df = deduplicate_file_changes(raw_df)
    validation = validate_file_changes(dedup_df, raise_on_error=True)

    if validation["rows"] == 0:
        quality = {
            "validation": validation,
            "file_week": {
                "file_week_rows": 0,
                "churn_total": 0,
                "loc_null": 0,
                "loc_negative": 0,
                "loc_zero": 0,
                "churn_rel_null": 0,
                "delete_ratio_rows": 0,
                "delete_ratio_null": 0,
            },
            "entropy": {
                "entropy_rows": 0,
                "null_rows": 0,
                "zero_file_weeks": 0,
                "single_file_weeks": 0,
                "bad_values": 0,
            },
        }
        if config.metadata_path:
            _write_json(config.metadata_path, quality)
        return MetricsRunResult(
            repos=config.repos,
            weeks_count=0,
            file_week_rows=0,
            entropy_rows=0,
            quality=quality,
            batch_ids={},
        )

    file_week_base = build_file_week(dedup_df)
    assert_unique_file_week(file_week_base)

    entropy_df = compute_entropy(file_week_base, salt_buckets=config.salt_buckets)
    entropy_stats = validate_entropy(entropy_df)

    file_week_full = attach_entropy_contrib(file_week_base, entropy_df)
    file_week_full = attach_delete_ratio(file_week_full, dedup_df)
    file_week_stats = collect_file_week_quality(file_week_full)
    file_week_stats.update(collect_delete_ratio_quality(file_week_full))

    file_week_ch = file_week_full.select(*CH_FILE_WEEK_COLUMNS)

    weeks_scope = _collect_weeks_scope(entropy_df)
    repos_found = tuple(sorted({item["repo"] for item in weeks_scope}))
    version = config.source_version or datetime.now(timezone.utc).isoformat()

    quality = {
        "source_version": version,
        "repos": list(repos_found),
        "weeks_count": len(weeks_scope),
        "validation": validation,
        "file_week": file_week_stats,
        "entropy": entropy_stats,
        "delete_ratio_status": "DEC-22: sum(deleted)/churn_abs; NULL khi churn_abs=0",
    }

    batch_ids: dict[str, str] = {}
    skipped: list[str] = []

    if config.write_clickhouse:
        assert client is not None
        sink = ClickHouseSink(client)
        sink.ensure_schema()
        scope = {"weeks": weeks_scope}

        for table, df in (
            ("file_week_metrics", file_week_ch),
            ("repo_week_entropy", entropy_df.select(*ENTROPY_COLUMNS)),
        ):
            batch_id = _deterministic_batch_id(table, scope, version)
            batch_ids[table] = batch_id
            handle = sink.begin_batch(
                batch_id=batch_id,
                source="spark_stream",
                source_version=version,
                scope=scope,
                mode="replace_scope",
                target_table=table,
                force=config.force,
            )
            if handle.skipped:
                skipped.append(table)
                continue
            sink.replace_table_scope(handle, table, df)
            sink.commit_batch(handle)

    if config.output_parquet_root is not None:
        _write_parquet(file_week_full, entropy_df, config.output_parquet_root)

    if config.metadata_path is not None:
        _write_json(config.metadata_path, quality)

    return MetricsRunResult(
        repos=repos_found,
        weeks_count=len(weeks_scope),
        file_week_rows=int(file_week_stats["file_week_rows"]),
        entropy_rows=int(entropy_stats["entropy_rows"]),
        quality=quality,
        batch_ids=batch_ids,
        skipped_tables=tuple(skipped),
    )


# ---------------------------------------------------------------------------
# Đọc dữ liệu
# ---------------------------------------------------------------------------
def _read_from_clickhouse(
    spark: SparkSession, client: ClickHouseClient, config: MetricsJobConfig
) -> DataFrame:
    where_parts: list[str] = []
    if config.repos:
        repo_list = ", ".join(sql_str(repo) for repo in config.repos)
        where_parts.append(f"repo IN ({repo_list})")
    if config.start_week is not None:
        where_parts.append(
            f"committed_at >= {sql_str(config.start_week.isoformat() + ' 00:00:00')}"
        )
    if config.end_week is not None:
        end_exclusive = config.end_week + timedelta(days=7)
        where_parts.append(
            f"committed_at < {sql_str(end_exclusive.isoformat() + ' 00:00:00')}"
        )

    where_sql = (" WHERE " + " AND ".join(where_parts)) if where_parts else ""
    sql = (
        "SELECT repo, commit_hash, file_path, committed_at, author_email, "
        "added_lines, deleted_lines, loc_after "
        f"FROM file_changes FINAL{where_sql}"
    )
    rows = client.query(sql)
    parsed = [_coerce_ch_row(row) for row in rows]
    df = spark.createDataFrame(parsed, schema=_CH_INPUT_SCHEMA)
    return df.withColumn(
        "week_start", F.to_date(F.date_trunc("week", F.col("author_date")))
    ).select(*FILE_CHANGE_COLUMNS)


def _read_from_parquet(spark: SparkSession, config: MetricsJobConfig) -> DataFrame:
    repos = config.repos or tuple(list_cleaned_repos(config.cleaned_root))
    frames = [
        read_file_changes(
            spark,
            config.cleaned_root,
            repo=repo,
            start_week=config.start_week,
            end_week=config.end_week,
        )
        for repo in repos
    ]
    df = frames[0]
    for extra in frames[1:]:
        df = df.unionByName(extra)
    return df


def _coerce_ch_row(row: dict[str, Any]) -> dict[str, Any]:
    committed = row["committed_at"]
    if isinstance(committed, str):
        text = committed.strip().replace("Z", "+00:00")
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    elif isinstance(committed, datetime):
        dt = committed.astimezone(timezone.utc).replace(tzinfo=None) if committed.tzinfo else committed
    else:
        raise ValueError(f"committed_at không hợp lệ từ ClickHouse: {committed!r}")

    return {
        "repo": str(row["repo"]),
        "commit_hash": str(row["commit_hash"]),
        "file_path": str(row["file_path"]),
        "author_date": dt,
        "author_email": str(row["author_email"]),
        "added_lines": int(row["added_lines"]) if row.get("added_lines") is not None else None,
        "deleted_lines": int(row["deleted_lines"]) if row.get("deleted_lines") is not None else None,
        "loc_after": int(row["loc_after"]) if row.get("loc_after") is not None else None,
    }


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _validate_week_bounds(start_week: date | None, end_week: date | None) -> None:
    if start_week is not None and start_week.weekday() != 0:
        raise ValueError(f"start_week phải là thứ Hai, nhận {start_week.isoformat()}")
    if end_week is not None and end_week.weekday() != 0:
        raise ValueError(f"end_week phải là thứ Hai, nhận {end_week.isoformat()}")
    if start_week is not None and end_week is not None and start_week > end_week:
        raise ValueError(f"start_week {start_week} > end_week {end_week}")


def _collect_weeks_scope(entropy_df: DataFrame) -> list[dict[str, str]]:
    rows = entropy_df.select("repo", "week_start").distinct().collect()
    pairs = sorted((str(row["repo"]), row["week_start"].isoformat()) for row in rows)
    return [{"repo": repo, "week_start": week} for repo, week in pairs]


def _deterministic_batch_id(
    table: str, scope: dict[str, Any], source_version: str
) -> str:
    payload = json.dumps(
        {"table": table, "scope": scope, "source_version": source_version},
        sort_keys=True,
        separators=(",", ":"),
    )
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()[:24]
    return f"spark:met01:{table}:{digest}"


def _write_parquet(
    file_week: DataFrame, entropy: DataFrame, output_root: Path
) -> None:
    (
        file_week.write.mode("overwrite")
        .partitionBy("repo", "week_start")
        .parquet((output_root / "file_week").as_posix())
    )
    (
        entropy.write.mode("overwrite")
        .partitionBy("repo")
        .parquet((output_root / "repo_week_entropy").as_posix())
    )


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )

"""Pipeline chuẩn hóa một repository: parser Parquet → normalized Parquet.

Output giữ tên cột vật lý của dataset ``data/cleaned`` hiện tại (``repo``,
``author_date``) để SYNC-01/registry hiện có dùng được; lớp feed
(``ingestion.normalization.feed``) map sang tên contract (``repo_id``,
``committed_at``) cho KFK-01.

Ghi theo từng repo, atomic: ghi vào ``_partial/<stamp>``, quarantine output cũ
(nếu ``--force``), rồi rename ``repo=<id>``. Không đụng repo khác.
"""

from __future__ import annotations

import json
import os
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .cleaning import (
    clean_dataset,
    filter_counts,
    load_cleaning_rules,
)
from .deltas import ParserRunner, prepare_delta_parquet_dirs
from .loc import (
    LocError,
    build_forest_dataframe,
    compute_loc_from_file_changes,
    first_parent_rows,
    number_forest,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_INPUT_ROOT = PROJECT_ROOT / "data" / "parquet"
DEFAULT_OUTPUT_ROOT = PROJECT_ROOT / "data" / "cleaned"
DEFAULT_RAW_ROOT = PROJECT_ROOT / "data" / "raw"
DEFAULT_DELTA_PARQUET_ROOT = PROJECT_ROOT / "data" / "parquet_deltas"
DEFAULT_DELTA_CHECKPOINT_ROOT = PROJECT_ROOT / "data" / "checkpoints_deltas"

SCHEMA_VERSION = 1
SOURCE_SCHEMA_VERSION = 1
DATASETS = ("file_changes", "commits")
UNRESOLVED_GAPS: tuple[str, ...] = ()


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("w", encoding="utf-8", newline="\n") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)


def repo_dataset_files(repo_dir: Path, dataset: str) -> list[Path]:
    files = list(repo_dir.glob(f"year=*/week_start=*/{dataset}/*.parquet"))
    return sorted(files)


def _read_dataset(
    spark: SparkSession,
    repo_dir: Path,
    dataset: str,
    columns: list[str],
) -> DataFrame | None:
    files = repo_dataset_files(repo_dir, dataset)
    if not files:
        return None
    df = spark.read.parquet(*[path.as_posix() for path in files])
    missing = [column for column in columns if column not in df.columns]
    if missing:
        raise ValueError(
            f"[{repo_dir.name}] dataset {dataset} thiếu cột bắt buộc: {missing}"
        )
    return df.select(*columns)


def read_repo_commits(spark: SparkSession, repo_dir: Path) -> DataFrame | None:
    return _read_dataset(
        spark,
        repo_dir,
        "commits",
        [
            "repo",
            "commit_hash",
            "parent_hashes",
            "author_date",
            "author_name",
            "author_email",
            "subject",
            "body",
        ],
    )


def read_repo_file_changes(spark: SparkSession, repo_dir: Path) -> DataFrame | None:
    return _read_dataset(
        spark,
        repo_dir,
        "file_changes",
        [
            "repo",
            "commit_hash",
            "file_path",
            "author_date",
            "author_name",
            "author_email",
            "added_lines",
            "deleted_lines",
            "loc_after",
            "is_bugfix",
            "churn_type",
            "schema_version",
            "updated_at",
        ],
    )


def _add_partition_columns(df: DataFrame) -> DataFrame:
    week_ts = F.date_trunc("week", F.col("author_date"))
    return (
        df.withColumn("week_start", F.date_format(week_ts, "yyyy-MM-dd"))
        .withColumn("year", F.year(week_ts))
    )


def _target_dir(output_root: Path, dataset: str, repo_id: str) -> Path:
    return output_root / dataset / f"repo={repo_id}"


def _check_targets(output_root: Path, repo_id: str, force: bool) -> None:
    existing = [
        _target_dir(output_root, dataset, repo_id)
        for dataset in DATASETS
        if _target_dir(output_root, dataset, repo_id).exists()
    ]
    if existing and not force:
        listing = ", ".join(str(path) for path in existing)
        raise FileExistsError(
            f"Output đã tồn tại cho {repo_id}: {listing}; dùng --force để ghi đè."
        )


def _quarantine_target(
    target: Path,
    quarantine_root: Path,
    stamp: str,
    dataset: str,
    repo_id: str,
) -> None:
    destination = quarantine_root / stamp / dataset / f"repo={repo_id}"
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.move(str(target), str(destination))


def _publish_repo_outputs(
    *,
    temp_root: Path,
    output_root: Path,
    repo_id: str,
    stamp: str,
) -> None:
    quarantine_root = output_root / "_quarantine"
    for dataset in ("file_changes", "commits"):
        source = temp_root / dataset / f"repo={repo_id}"
        target = _target_dir(output_root, dataset, repo_id)
        if not source.is_dir():
            # Repo có 0 hàng sau lọc: vẫn tạo thư mục rỗng để layout tất định.
            source.mkdir(parents=True, exist_ok=True)
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.exists():
            _quarantine_target(target, quarantine_root, stamp, dataset, repo_id)
        os.replace(str(source), str(target))


def _loc_stats(loc: DataFrame) -> dict[str, int]:
    row = loc.agg(
        F.count("*").alias("rows"),
        F.sum(F.when(F.col("loc_after") < 0, 1).otherwise(0)).alias("negative"),
        F.sum(F.when(~F.col("loc_confident"), 1).otherwise(0)).alias("unconfident"),
    ).first()
    return {
        "rows": int(row["rows"] or 0),
        "negative": int(row["negative"] or 0),
        "unconfident": int(row["unconfident"] or 0),
    }


def _write_repo_meta(output_root: Path, meta: dict[str, Any]) -> None:
    repo_id = meta["repo"]
    _write_json(output_root / "_meta" / f"repo={repo_id}.json", meta)

    run_path = output_root / "_meta" / "run.json"
    payload: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "source_schema_version": SOURCE_SCHEMA_VERSION,
        "updated_at": _iso(_utc_now()),
        "repos": [],
    }
    if run_path.is_file():
        try:
            with run_path.open("r", encoding="utf-8") as handle:
                payload = json.load(handle)
        except (OSError, json.JSONDecodeError):
            pass
    repos = [
        item for item in payload.get("repos", []) if item.get("repo") != repo_id
    ]
    repos.append(meta)
    payload["repos"] = sorted(repos, key=lambda item: item["repo"])
    payload["updated_at"] = _iso(_utc_now())
    payload["schema_version"] = SCHEMA_VERSION
    payload["source_schema_version"] = SOURCE_SCHEMA_VERSION
    _write_json(run_path, payload)


def _merge_delta_commits(
    spark: SparkSession,
    bootstrap: DataFrame,
    delta_dirs: list[Path],
) -> DataFrame:
    merged = bootstrap
    for d_dir in delta_dirs:
        delta_df = read_repo_commits(spark, d_dir)
        if delta_df is not None:
            merged = merged.unionByName(delta_df)
    if delta_dirs:
        merged = merged.dropDuplicates(["repo", "commit_hash"])
    return merged


def _merge_delta_file_changes(
    spark: SparkSession,
    bootstrap: DataFrame,
    delta_dirs: list[Path],
) -> DataFrame:
    merged = bootstrap
    for d_dir in delta_dirs:
        delta_df = read_repo_file_changes(spark, d_dir)
        if delta_df is not None:
            merged = merged.unionByName(delta_df)
    if delta_dirs:
        w = Window.partitionBy("repo", "commit_hash", "file_path").orderBy(
            F.col("updated_at").desc_nulls_last()
        )
        merged = (
            merged.withColumn("_rn", F.row_number().over(w))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
        )
    return merged


def normalize_repository(
    spark: SparkSession,
    repo_dir: Path,
    output_root: Path,
    rules: dict[str, Any],
    *,
    reference_time: datetime | None = None,
    force: bool = False,
    shuffle_partitions: int = 8,
    broadcast_forest: str = "auto",
    raw_root: Path | None = DEFAULT_RAW_ROOT,
    delta_parquet_root: Path = DEFAULT_DELTA_PARQUET_ROOT,
    delta_checkpoint_root: Path = DEFAULT_DELTA_CHECKPOINT_ROOT,
    parser_runner: ParserRunner | None = None,
) -> dict[str, Any]:
    """Chuẩn hóa một repository; raise lỗi để caller xử lý theo repo."""
    repo_id = repo_dir.name.removeprefix("repo=")
    _check_targets(output_root, repo_id, force)

    started_monotonic = time.monotonic()
    reference = reference_time or _utc_now()

    commits = read_repo_commits(spark, repo_dir)
    file_changes = read_repo_file_changes(spark, repo_dir)
    has_bootstrap = commits is not None and file_changes is not None

    delta_dirs: list[Path] = []
    if raw_root is not None:
        delta_dirs = prepare_delta_parquet_dirs(
            repo_id,
            repo_dir,
            raw_root=raw_root,
            delta_parquet_root=delta_parquet_root,
            delta_checkpoint_root=delta_checkpoint_root,
            has_bootstrap_data=has_bootstrap,
            parser_runner=parser_runner,
            force_parse_deltas=force,
        )

    if not has_bootstrap:
        meta = {
            "repo": repo_id,
            "status": "skipped",
            "reason": "missing_parser_dataset",
            "source_parquet": str(repo_dir),
            "generated_at": _iso(reference),
            "unresolved_gaps": list(UNRESOLVED_GAPS),
        }
        _write_repo_meta(output_root, meta)
        return meta

    assert commits is not None and file_changes is not None
    if delta_dirs:
        commits = _merge_delta_commits(spark, commits, delta_dirs)
        file_changes = _merge_delta_file_changes(spark, file_changes, delta_dirs)

    commit_rows = first_parent_rows(commits)
    forest_rows, forest_summary = number_forest(repo_id, commit_rows)
    del commit_rows

    forest = build_forest_dataframe(
        spark, forest_rows, num_partitions=shuffle_partitions
    )
    del forest_rows

    if broadcast_forest == "auto":
        use_broadcast = forest_summary["commits"] <= 500_000
    else:
        use_broadcast = broadcast_forest == "true"

    loc_raw = compute_loc_from_file_changes(
        file_changes,
        forest,
        broadcast_forest=use_broadcast,
    )
    loc_summary = _loc_stats(loc_raw)

    counts = filter_counts(
        commits,
        file_changes,
        rules,
        reference_time=reference,
    )

    cleaned_commits, cleaned_fc = clean_dataset(
        commits,
        file_changes,
        rules,
        reference_time=reference,
        df_loc=loc_raw,
        require_loc=True,
    )

    updated_at = F.lit(reference).cast("timestamp")
    cleaned_fc = (
        _add_partition_columns(cleaned_fc)
        .withColumn("schema_version", F.lit(SCHEMA_VERSION).cast("int"))
        .withColumn("updated_at", updated_at)
    )
    cleaned_commits = (
        _add_partition_columns(cleaned_commits)
        .withColumn("schema_version", F.lit(SCHEMA_VERSION).cast("int"))
        .withColumn("updated_at", updated_at)
    )

    rows_fc = cleaned_fc.count()
    rows_commits = cleaned_commits.count()
    loc_null = cleaned_fc.filter(F.col("loc_after").isNull()).count()

    stamp = _utc_now().strftime("%Y%m%dT%H%M%S%fZ")
    temp_root = output_root / "_partial" / stamp
    try:
        (
            cleaned_fc.repartition(shuffle_partitions, "repo", "year", "week_start")
            .write.mode("overwrite")
            .option("compression", "zstd")
            .partitionBy("repo", "year", "week_start")
            .parquet(str(temp_root / "file_changes"))
        )
        (
            cleaned_commits.repartition(shuffle_partitions, "repo", "year", "week_start")
            .write.mode("overwrite")
            .option("compression", "zstd")
            .partitionBy("repo", "year", "week_start")
            .parquet(str(temp_root / "commits"))
        )
        _publish_repo_outputs(
            temp_root=temp_root,
            output_root=output_root,
            repo_id=repo_id,
            stamp=stamp,
        )
    finally:
        shutil.rmtree(temp_root, ignore_errors=True)

    elapsed = round(time.monotonic() - started_monotonic, 1)
    meta: dict[str, Any] = {
        "repo": repo_id,
        "status": "success",
        "schema_version": SCHEMA_VERSION,
        "source_schema_version": SOURCE_SCHEMA_VERSION,
        "generated_at": _iso(reference),
        "reference_time": _iso(reference),
        "parquet_dir": str(repo_dir),
        "output_file_changes": str(_target_dir(output_root, "file_changes", repo_id)),
        "output_commits": str(_target_dir(output_root, "commits", repo_id)),
        "rows_file_changes": rows_fc,
        "rows_commits": rows_commits,
        "loc_rows_raw": loc_summary["rows"],
        "loc_null": loc_null,
        "loc_negative": loc_summary["negative"],
        "loc_unconfident": loc_summary["unconfident"],
        "broadcast_forest": use_broadcast,
        "filtered": counts,
        "forest": forest_summary,
        "elapsed_seconds": elapsed,
        "incremental_runs_merged": len(delta_dirs),
        "gap_decisions": {
            "GAP-19": "DEC-29 (giữ --no-renames + lọc 0/0; mở rộng deferred Stage 3)",
            "GAP-25": "DEC-29 (ghép bootstrap + delta Parquet trước khi tính LOC)",
        },
        "unresolved_gaps": list(UNRESOLVED_GAPS),
    }
    _write_repo_meta(output_root, meta)
    return meta


def repo_dirs(input_root: Path, selected: list[str] | None = None) -> list[Path]:
    dirs = sorted(path for path in input_root.glob("repo=*") if path.is_dir())
    if selected:
        targets = {
            name if name.startswith("repo=") else f"repo={name}" for name in selected
        }
        dirs = [path for path in dirs if path.name in targets]
    return dirs


def normalize_repositories(
    spark: SparkSession,
    input_root: Path,
    output_root: Path,
    rules: dict[str, Any],
    *,
    repos: list[str] | None = None,
    reference_time: datetime | None = None,
    force: bool = False,
    shuffle_partitions: int = 8,
    broadcast_forest: str = "auto",
    raw_root: Path | None = DEFAULT_RAW_ROOT,
    delta_parquet_root: Path = DEFAULT_DELTA_PARQUET_ROOT,
    delta_checkpoint_root: Path = DEFAULT_DELTA_CHECKPOINT_ROOT,
    parser_runner: ParserRunner | None = None,
) -> tuple[list[dict[str, Any]], list[tuple[str, str]]]:
    """Chuẩn hóa tuần tự; một repo lỗi không chặn repo khác."""
    successes: list[dict[str, Any]] = []
    failures: list[tuple[str, str]] = []
    for repo_dir in repo_dirs(input_root, repos):
        repo_id = repo_dir.name.removeprefix("repo=")
        try:
            meta = normalize_repository(
                spark,
                repo_dir,
                output_root,
                rules,
                reference_time=reference_time,
                force=force,
                shuffle_partitions=shuffle_partitions,
                broadcast_forest=broadcast_forest,
                raw_root=raw_root,
                delta_parquet_root=delta_parquet_root,
                delta_checkpoint_root=delta_checkpoint_root,
                parser_runner=parser_runner,
            )
            successes.append(meta)
        except Exception as exc:  # noqa: BLE001 - tiếp tục repo khác theo yêu cầu
            failures.append((repo_id, str(exc)))
            print(f"[{repo_id}] LỖI: {exc}", flush=True)
            try:
                _write_repo_meta(
                    output_root,
                    {
                        "repo": repo_id,
                        "status": "failed",
                        "error": str(exc),
                        "generated_at": _iso(_utc_now()),
                        "unresolved_gaps": list(UNRESOLVED_GAPS),
                    },
                )
            except OSError as meta_error:
                print(f"[{repo_id}] Không ghi được metadata lỗi: {meta_error}", flush=True)
    return successes, failures

"""Xây dựng bảng metrics churn/entropy từ cleaned Parquet.

Luồng cho mỗi repo:
  cleaned/file_changes
    -> khử trùng lặp (repo, commit_hash, file_path)
    -> build_file_week (churn_abs, churn_rel, loc_after_week_end, ...)
    -> compute_entropy (batch thuần, độc lập streaming)
    -> attach_entropy_contrib
    -> ghi Parquet partition (repo, week_start) + repo_week_entropy.

Ghi idempotent:
- Full run: ghi vào data/metrics/_staging/<run_id> rồi thay thế thư mục đích.
- Scoped run: ghi đè động đúng partition (repo, week_start) của file_week;
  riêng entropy được tính lại toàn repo và thay thế repo=<tên> để tránh ghép
  sai partition chỉ có repo.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import time
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from processing.entropy import (
    attach_entropy_contrib,
    compute_entropy,
    validate_entropy,
)
from processing.metrics import (
    MetricsValidationError,
    assert_unique_file_week,
    build_file_week,
    collect_file_week_quality,
    deduplicate_file_changes,
    list_cleaned_repos,
    read_file_changes,
    validate_file_changes,
)
from processing.spark import (
    PROJECT_ROOT,
    configure_console_encoding,
    create_spark_session,
)

DEFAULT_CLEANED_ROOT = PROJECT_ROOT / "data" / "cleaned" / "file_changes"
DEFAULT_OUTPUT_ROOT = PROJECT_ROOT / "data" / "metrics"
METRICS_SCHEMA_VERSION = 1


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("w", encoding="utf-8", newline="\n") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
        handle.flush()
    tmp.replace(path)


def _check_free_space(min_free_gb: float) -> None:
    free_gb = shutil.disk_usage(PROJECT_ROOT).free / (1024**3)
    if free_gb < min_free_gb:
        raise RuntimeError(
            f"Chỉ còn {free_gb:.1f} GB trống, dưới ngưỡng {min_free_gb:.1f} GB."
        )


def _replace_dir(source: Path, target: Path) -> None:
    """Thay thế thư mục đích bằng thư mục nguồn, có thể phục hồi khi lỗi."""
    target.parent.mkdir(parents=True, exist_ok=True)
    backup = target.with_name(target.name + f".__old__{os.getpid()}")
    if backup.exists():
        shutil.rmtree(backup, ignore_errors=True)
    if target.exists():
        target.replace(backup)
    try:
        source.replace(target)
    except Exception:
        if backup.exists() and not target.exists():
            backup.replace(target)
        raise
    if backup.exists():
        shutil.rmtree(backup, ignore_errors=True)


def _write_file_week(
    df: DataFrame,
    path: Path,
    shuffle_partitions: int,
    mode: str,
    repartition_keys: bool = True,
) -> None:
    out = df
    if repartition_keys:
        # Gom mỗi (repo, week_start) về một task để mỗi partition chỉ sinh 1 file.
        # Số task ghi tối thiểu 32 để không tuần tự hoá khi có hàng nghìn
        # partition (repo, week_start); số file không đổi vì khóa đã được hash.
        write_partitions = max(shuffle_partitions, 32)
        out = out.repartition(write_partitions, "repo", "week_start")
    (
        out.write.mode(mode)
        .option("compression", "zstd")
        .option("maxRecordsPerFile", 5_000_000)
        .partitionBy("repo", "week_start")
        .parquet(str(path))
    )


def _write_entropy(df: DataFrame, path: Path, mode: str) -> None:
    (
        df.coalesce(1)
        .write.mode(mode)
        .option("compression", "zstd")
        .partitionBy("repo")
        .parquet(str(path))
    )


def build_repo_metrics(
    spark: SparkSession,
    repo: str,
    cleaned_root: Path,
    start_week: date | None = None,
    end_week: date | None = None,
    salt_buckets: int = 0,
    strict: bool = False,
) -> dict[str, Any]:
    """Tính file_week + entropy cho một repo.

    Entropy luôn được tính trên toàn bộ lịch sử của repo (kể cả khi chỉ ghi
    một khoảng tuần) để bảo đảm thay thế partition repo=<tên> là an toàn.
    """
    started = time.monotonic()
    raw = read_file_changes(spark, cleaned_root, repo=repo)
    input_rows = int(raw.count())
    deduped = deduplicate_file_changes(raw)
    dedup_rows = int(deduped.count())

    validation = validate_file_changes(
        deduped, raise_on_error=strict
    )

    # Cache từng tầng để các bước quality/entropy/write không tính lại groupBy.
    base = build_file_week(deduped).persist(StorageLevel.MEMORY_AND_DISK)
    entropy = compute_entropy(
        base, salt_buckets=salt_buckets
    ).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        entropy_stats = validate_entropy(entropy)
        attached = attach_entropy_contrib(base, entropy).persist(
            StorageLevel.MEMORY_AND_DISK
        )
        # Materialize trước khi bỏ cache base để không tính lại groupBy.
        attached.count()
        base.unpersist()
        file_week_full = attached

        if start_week is not None:
            file_week_full = file_week_full.filter(
                F.col("week_start") >= F.lit(start_week)
            )
        if end_week is not None:
            file_week_full = file_week_full.filter(
                F.col("week_start") <= F.lit(end_week)
            )

        if strict:
            assert_unique_file_week(file_week_full)

        quality = collect_file_week_quality(file_week_full)
        week_row = (
            file_week_full.agg(
                F.countDistinct("week_start").alias("weeks"),
                F.min("week_start").alias("min_week"),
                F.max("week_start").alias("max_week"),
            )
            .first()
            .asDict()
        )
    except Exception:
        base.unpersist()
        entropy.unpersist()
        raise
    elapsed = round(time.monotonic() - started, 1)

    return {
        "repo": repo,
        "status": "success",
        "input_rows": input_rows,
        "dedup_rows": dedup_rows,
        "duplicate_rows": input_rows - dedup_rows,
        "validation": validation,
        "file_week_rows": quality["file_week_rows"],
        "churn_total": quality["churn_total"],
        "loc_null": quality["loc_null"],
        "loc_negative": quality["loc_negative"],
        "loc_zero": quality["loc_zero"],
        "churn_rel_null": quality["churn_rel_null"],
        "weeks": int(week_row["weeks"] or 0),
        "min_week": str(week_row["min_week"]) if week_row["min_week"] else None,
        "max_week": str(week_row["max_week"]) if week_row["max_week"] else None,
        "entropy": entropy_stats,
        "salt_buckets": salt_buckets,
        "elapsed_seconds": elapsed,
        "file_week": file_week_full,
        "entropy_df": entropy,
        "cache_df": attached,
    }


def _summarise_repos(repo_meta: list[dict[str, Any]]) -> dict[str, Any]:
    totals = {
        "repos": len(repo_meta),
        "input_rows": 0,
        "dedup_rows": 0,
        "duplicate_rows": 0,
        "file_week_rows": 0,
        "churn_total": 0,
        "loc_null": 0,
        "loc_negative": 0,
        "loc_zero": 0,
        "churn_rel_null": 0,
        "entropy_rows": 0,
        "entropy_null_rows": 0,
        "entropy_zero_file_weeks": 0,
        "entropy_single_file_weeks": 0,
    }
    for item in repo_meta:
        for key in (
            "input_rows",
            "dedup_rows",
            "duplicate_rows",
            "file_week_rows",
            "churn_total",
            "loc_null",
            "loc_negative",
            "loc_zero",
            "churn_rel_null",
        ):
            totals[key] += int(item.get(key) or 0)
        entropy = item.get("entropy", {})
        totals["entropy_rows"] += int(entropy.get("entropy_rows") or 0)
        totals["entropy_null_rows"] += int(entropy.get("null_rows") or 0)
        totals["entropy_zero_file_weeks"] += int(
            entropy.get("zero_file_weeks") or 0
        )
        totals["entropy_single_file_weeks"] += int(
            entropy.get("single_file_weeks") or 0
        )
    return totals


def run_build(
    spark: SparkSession,
    cleaned_root: Path,
    output_root: Path,
    repos: list[str],
    start_week: date | None = None,
    end_week: date | None = None,
    salt_buckets: int = 0,
    strict: bool = False,
    shuffle_partitions: int = 8,
    driver_memory: str = "4g",
    master: str = "local[*]",
) -> dict[str, Any]:
    """Chạy toàn bộ pipeline ghi metrics; trả về metadata của run."""
    full_run = start_week is None and end_week is None
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    staging = output_root / "_staging" / run_id
    if staging.exists():
        shutil.rmtree(staging)
    staging.mkdir(parents=True, exist_ok=True)

    target_file_week = output_root / "file_week"
    target_entropy = output_root / "repo_week_entropy"
    started_at = _utc_now()
    repo_meta: list[dict[str, Any]] = []
    failures: list[str] = []

    for repo in repos:
        print(f"--- metrics {repo}: bắt đầu ---", flush=True)
        try:
            result = build_repo_metrics(
                spark,
                repo,
                cleaned_root,
                start_week=start_week,
                end_week=end_week,
                salt_buckets=salt_buckets,
                strict=strict,
            )
            file_week = result.pop("file_week")
            entropy = result.pop("entropy_df")
            cached = result.pop("cache_df")
            try:
                if full_run:
                    _write_file_week(
                        file_week,
                        staging / "file_week",
                        shuffle_partitions=shuffle_partitions,
                        mode="append",
                    )
                    _write_entropy(
                        entropy, staging / "repo_week_entropy", mode="append"
                    )
                else:
                    _write_file_week(
                        file_week,
                        target_file_week,
                        shuffle_partitions=shuffle_partitions,
                        mode="overwrite",
                    )
                    entropy_staging = staging / f"entropy_{repo}"
                    _write_entropy(
                        entropy, entropy_staging, mode="overwrite"
                    )
                    _replace_dir(
                        entropy_staging / f"repo={repo}",
                        target_entropy / f"repo={repo}",
                    )
            finally:
                cached.unpersist()
                entropy.unpersist()
            repo_meta.append(result)
            print(
                f"--- metrics {repo}: xong {result['file_week_rows']:,} "
                f"file-week, {result['entropy']['entropy_rows']:,} tuần "
                f"trong {result['elapsed_seconds']}s ---",
                flush=True,
            )
        except Exception as exc:  # noqa: BLE001 - tổng hợp lỗi theo repo
            print(f"[{repo}] LỖI: {exc}", flush=True)
            failures.append(f"{repo}: {exc}")

    if failures:
        raise RuntimeError(
            "Một số repo thất bại, không thay thế dữ liệu đích: "
            + "; ".join(failures)
        )

    if full_run:
        for name in ("file_week", "repo_week_entropy"):
            (staging / name / "_SUCCESS").write_text("", encoding="utf-8")
        _replace_dir(staging / "file_week", target_file_week)
        _replace_dir(staging / "repo_week_entropy", target_entropy)

    finished_at = _utc_now()
    meta: dict[str, Any] = {
        "metrics_schema_version": METRICS_SCHEMA_VERSION,
        "run_id": run_id,
        "started_at": started_at,
        "finished_at": finished_at,
        "mode": "full" if full_run else "scoped",
        "scope": {
            "repos": repos,
            "start_week": str(start_week) if start_week else None,
            "end_week": str(end_week) if end_week else None,
            "entropy_scope": "full_repo",
        },
        "config": {
            "salt_buckets": salt_buckets,
            "strict": strict,
            "shuffle_partitions": shuffle_partitions,
            "driver_memory": driver_memory,
            "master": master,
        },
        "outputs": {
            "file_week": str(target_file_week),
            "repo_week_entropy": str(target_entropy),
        },
        "repos": repo_meta,
        "totals": _summarise_repos(repo_meta),
    }
    _write_json(output_root / "_meta" / "run.json", meta)
    for item in repo_meta:
        _write_json(
            output_root / "_meta" / "repos" / f"repo={item['repo']}.json",
            item,
        )
    if staging.exists():
        shutil.rmtree(staging, ignore_errors=True)
    return meta


def _parse_week(value: str | None, name: str) -> date | None:
    if value is None:
        return None
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"{name} phải có dạng YYYY-MM-DD"
        ) from exc
    if parsed.weekday() != 0:
        raise argparse.ArgumentTypeError(
            f"{name} phải là thứ Hai (week_start), nhận được {parsed}."
        )
    return parsed


def main() -> None:
    configure_console_encoding()
    parser = argparse.ArgumentParser(
        description="Tính churn/entropy metrics từ cleaned Parquet"
    )
    parser.add_argument(
        "--cleaned-root", type=Path, default=DEFAULT_CLEANED_ROOT
    )
    parser.add_argument("--output-root", type=Path, default=DEFAULT_OUTPUT_ROOT)
    parser.add_argument(
        "--repo", action="append", default=[], help="Chọn repo (có thể lặp lại)"
    )
    parser.add_argument("--start-week", default=None)
    parser.add_argument("--end-week", default=None)
    parser.add_argument("--salt-buckets", type=int, default=0)
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Dừng nếu phát hiện hàng vi phạm quy ước dữ liệu.",
    )
    parser.add_argument("--driver-memory", default="4g")
    parser.add_argument("--cores", type=int, default=0)
    parser.add_argument("--shuffle-partitions", type=int, default=8)
    parser.add_argument("--min-free-gb", type=float, default=5.0)
    args = parser.parse_args()

    start_week = _parse_week(args.start_week, "--start-week")
    end_week = _parse_week(args.end_week, "--end-week")
    if start_week and end_week and start_week > end_week:
        raise SystemExit("--start-week phải <= --end-week")

    all_repos = list_cleaned_repos(args.cleaned_root)
    if args.repo:
        selected = {
            name.removeprefix("repo=") for name in args.repo
        }
        missing = selected - set(all_repos)
        if missing:
            raise SystemExit(
                "Không tìm thấy repo: " + ", ".join(sorted(missing))
            )
        repos = [name for name in all_repos if name in selected]
    else:
        repos = all_repos

    _check_free_space(args.min_free_gb)
    args.output_root.mkdir(parents=True, exist_ok=True)
    master = "local[*]" if args.cores <= 0 else f"local[{args.cores}]"
    spark = create_spark_session(
        app_name="churn-metrics",
        driver_memory=args.driver_memory,
        shuffle_partitions=args.shuffle_partitions,
        master=master,
    )
    try:
        meta = run_build(
            spark,
            args.cleaned_root,
            args.output_root,
            repos,
            start_week=start_week,
            end_week=end_week,
            salt_buckets=args.salt_buckets,
            strict=args.strict,
            shuffle_partitions=args.shuffle_partitions,
            driver_memory=args.driver_memory,
            master=master,
        )
        print(json.dumps(meta["totals"], ensure_ascii=False, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

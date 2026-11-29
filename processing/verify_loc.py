"""Kiểm chứng dữ liệu `loc_after` và đối chiếu với Git.

Module chỉ đọc dữ liệu và ghi report JSON trong `data/loc/_meta/`.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ingestion.config import repo_id_for
from processing.spark import PROJECT_ROOT, configure_console_encoding, create_spark_session


DEFAULT_PARQUET_ROOT = PROJECT_ROOT / "data" / "parquet"
DEFAULT_LOC_ROOT = PROJECT_ROOT / "data" / "loc"
DEFAULT_CLEANED_ROOT = PROJECT_ROOT / "data" / "cleaned"
EMPTY_TREE_HASH = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"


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


def _dataset_files(repo_dir: Path, dataset: str) -> list[Path]:
    return sorted(repo_dir.glob(f"year=*/week_start=*/{dataset}/*.parquet"))


def _read_dataset(
    spark: SparkSession, repo_dir: Path, dataset: str
) -> DataFrame | None:
    files = _dataset_files(repo_dir, dataset)
    if not files:
        return None
    return spark.read.parquet(*[p.as_posix() for p in files])


def _read_loc(spark: SparkSession, loc_root: Path, repo_id: str) -> DataFrame | None:
    files = sorted((loc_root / f"repo={repo_id}").glob("*.parquet"))
    if not files:
        return None
    return spark.read.parquet(*[p.as_posix() for p in files])


def _load_local_repos() -> dict[str, Path]:
    config_path = PROJECT_ROOT / "config" / "repos.yaml"
    with config_path.open("r", encoding="utf-8") as handle:
        config = yaml.safe_load(handle)
    mapping: dict[str, Path] = {}
    for repo in config.get("repositories", []):
        repo_id = repo_id_for(repo.get("name", ""), repo.get("clone_url", ""))
        local_path = Path(repo.get("local_path", ""))
        if not local_path.is_absolute():
            local_path = PROJECT_ROOT / local_path
        mapping[repo_id] = local_path.resolve()
    return mapping


def _git_numstat_added(
    local_repo: Path,
    commit_hash: str,
    file_path: str,
) -> tuple[int | None, str | None]:
    """Trả về (số dòng của file tại commit, lỗi). `None` = binary/không có file."""
    argv = [
        "git",
        "-c",
        "core.quotepath=false",
        "-C",
        str(local_repo),
        "diff",
        "--numstat",
        "--no-renames",
        EMPTY_TREE_HASH,
        commit_hash,
        "--",
        file_path,
    ]
    try:
        proc = subprocess.run(
            argv,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
            timeout=120,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return None, str(exc)

    if proc.returncode != 0:
        return None, (proc.stderr or "").strip()[:300]
    line = (proc.stdout or "").strip().splitlines()
    if not line:
        # File không tồn tại tại commit (ví dụ hàng xóa file) => 0 dòng.
        return 0, None
    parts = line[0].split("\t", 2)
    if len(parts) < 2:
        return None, f"numstat không hợp lệ: {line[0]!r}"
    added, deleted = parts[0], parts[1]
    if added == "-" or deleted == "-":
        return None, "binary"
    return int(added), None


def _verify_git_sample(
    loc: DataFrame,
    local_repo: Path,
    sample_size: int,
    seed: int,
) -> dict[str, Any]:
    if sample_size <= 0:
        return {"sample_size": 0, "checked": 0, "mismatches": 0}
    rows = (
        loc.select("commit_hash", "file_path", "loc_after")
        .orderBy(F.rand(seed))
        .limit(sample_size)
        .collect()
    )
    checked = 0
    skipped = 0
    mismatches: list[dict[str, Any]] = []
    for row in rows:
        expected, error = _git_numstat_added(
            local_repo, row["commit_hash"], row["file_path"]
        )
        if error == "binary" or expected is None:
            skipped += 1
            continue
        checked += 1
        actual = int(row["loc_after"]) if row["loc_after"] is not None else None
        if actual != expected:
            mismatches.append(
                {
                    "commit": row["commit_hash"],
                    "file_path": row["file_path"],
                    "expected": expected,
                    "actual": actual,
                    "error": error,
                }
            )
    return {
        "sample_size": sample_size,
        "checked": checked,
        "skipped": skipped,
        "mismatches": len(mismatches),
        "mismatch_samples": mismatches[:20],
    }


def _verify_cleaned(
    spark: SparkSession,
    cleaned_root: Path,
    repo_id: str,
    loc: DataFrame,
) -> dict[str, Any] | None:
    cleaned_repo = cleaned_root / "file_changes" / f"repo={repo_id}"
    files = sorted(cleaned_repo.glob("year=*/week_start=*/*.parquet"))
    if not files:
        return None
    # Cột repo/year/week_start chỉ nằm trong đường dẫn partition, phải đọc cả thư mục.
    base_path = (cleaned_root / "file_changes").as_posix()
    cleaned = (
        spark.read.option("basePath", base_path)
        .parquet(cleaned_repo.as_posix())
        .select("repo", "commit_hash", "file_path", "loc_after")
    )
    loc_keys = loc.select("repo", "commit_hash", "file_path", "loc_after").dropDuplicates(
        ["repo", "commit_hash", "file_path"]
    )
    joined = cleaned.join(
        loc_keys,
        on=["repo", "commit_hash", "file_path"],
        how="left_anti",
    )
    missing = joined.count()
    null_loc = cleaned.filter(F.col("loc_after").isNull()).count()
    return {
        "cleaned_rows": cleaned.count(),
        "loc_missing": missing,
        "loc_null": null_loc,
    }


def verify_repo(
    spark: SparkSession,
    repo_dir: Path,
    loc_root: Path,
    cleaned_root: Path,
    local_repo: Path | None,
    git_sample: int,
    seed: int,
) -> dict[str, Any]:
    repo_id = repo_dir.name.removeprefix("repo=")
    commits = _read_dataset(spark, repo_dir, "commits")
    fc = _read_dataset(spark, repo_dir, "file_changes")
    loc = _read_loc(spark, loc_root, repo_id)

    checks: dict[str, Any] = {}
    if commits is None or fc is None or loc is None:
        return {
            "repo": repo_id,
            "status": "skipped",
            "reason": "thiếu commits/file_changes/loc",
            "generated_at": _utc_now(),
        }

    first_parent = F.try_element_at(F.col("parent_hashes"), F.lit(1))
    commits_clean = commits.select(
        "commit_hash", first_parent.alias("first_parent")
    )

    checks["commits"] = commits.count()
    checks["duplicate_commit_keys"] = (
        commits.groupBy("commit_hash").count().filter(F.col("count") > 1).count()
    )
    checks["merge_commits"] = commits.filter(
        F.size(F.col("parent_hashes")) > 1
    ).count()

    checks["file_changes"] = fc.count()
    checks["duplicate_file_change_keys"] = (
        fc.groupBy("repo", "commit_hash", "file_path")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    dangling = (
        commits_clean.filter(F.col("first_parent").isNotNull())
        .select("first_parent")
        .distinct()
        .join(
            commits_clean.select(F.col("commit_hash").alias("first_parent")),
            on="first_parent",
            how="left_anti",
        )
        .count()
    )
    checks["dangling_first_parents"] = dangling

    loc_stats = loc.agg(
        F.count("*").alias("rows"),
        F.sum(F.when(F.col("loc_after") < 0, 1).otherwise(0)).alias("negative"),
        F.sum(F.when(F.col("loc_after").isNull(), 1).otherwise(0)).alias("null_loc"),
        F.max("loc_after").alias("max_loc"),
        F.sum(F.when(~F.col("loc_confident"), 1).otherwise(0)).alias(
            "unconfident"
        ),
    ).first()
    checks["loc_rows"] = int(loc_stats["rows"] or 0)
    checks["loc_negative"] = int(loc_stats["negative"] or 0)
    checks["loc_null"] = int(loc_stats["null_loc"] or 0)
    checks["loc_max"] = loc_stats["max_loc"]
    checks["loc_unconfident"] = int(loc_stats["unconfident"] or 0)

    cleaned = _verify_cleaned(spark, cleaned_root, repo_id, loc)
    if cleaned is not None:
        checks["cleaned"] = cleaned

    git_result: dict[str, Any] | None = None
    if local_repo is not None:
        git_result = _verify_git_sample(loc, local_repo, git_sample, seed)
        checks["git_sample"] = git_result

    report = {
        "repo": repo_id,
        "status": "ok",
        "generated_at": _utc_now(),
        "checks": checks,
    }
    return report


def main() -> None:
    configure_console_encoding()
    parser = argparse.ArgumentParser(description="Verify loc_after")
    parser.add_argument("--parquet-root", type=Path, default=DEFAULT_PARQUET_ROOT)
    parser.add_argument("--loc-root", type=Path, default=DEFAULT_LOC_ROOT)
    parser.add_argument("--cleaned-root", type=Path, default=DEFAULT_CLEANED_ROOT)
    parser.add_argument("--repo", action="append", default=[])
    parser.add_argument("--git-sample", type=int, default=0)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--driver-memory", default="4g")
    parser.add_argument("--shuffle-partitions", type=int, default=8)
    args = parser.parse_args()

    local_repos = _load_local_repos()
    repo_dirs = sorted(p for p in args.parquet_root.glob("repo=*") if p.is_dir())
    if args.repo:
        targets = {
            name if name.startswith("repo=") else f"repo={name}"
            for name in args.repo
        }
        repo_dirs = [p for p in repo_dirs if p.name in targets]

    spark = create_spark_session(
        app_name="churn-verify-loc",
        driver_memory=args.driver_memory,
        shuffle_partitions=args.shuffle_partitions,
    )
    failures: list[str] = []
    try:
        for repo_dir in repo_dirs:
            repo_id = repo_dir.name.removeprefix("repo=")
            try:
                report = verify_repo(
                    spark,
                    repo_dir,
                    args.loc_root,
                    args.cleaned_root,
                    local_repos.get(repo_id),
                    args.git_sample,
                    args.seed,
                )
                _write_json(
                    args.loc_root / "_meta" / f"verify={repo_id}.json",
                    report,
                )
                checks = report.get("checks", {})
                print(
                    f"[{repo_id}] {report['status']} "
                    f"commits={checks.get('commits')} "
                    f"fc={checks.get('file_changes')} "
                    f"loc={checks.get('loc_rows')} "
                    f"negative={checks.get('loc_negative')} "
                    f"dangling={checks.get('dangling_first_parents')} "
                    f"git={checks.get('git_sample', {}).get('mismatches', '-')}",
                    flush=True,
                )
            except Exception as exc:  # noqa: BLE001 - tiếp tục repo khác
                print(f"[{repo_id}] LỖI verify: {exc}", file=sys.stderr, flush=True)
                failures.append(repo_id)
    finally:
        spark.stop()

    if failures:
        raise SystemExit("Các repo verify lỗi: " + ", ".join(sorted(failures)))


if __name__ == "__main__":
    main()

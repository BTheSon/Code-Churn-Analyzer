"""Tính `loc_after` cho dữ liệu Git first-parent.

Ý tưởng: với mỗi file, `loc_after(c, f)` là tổng delta của các commit nằm trên
đường first-parent từ gốc tới `c`. Ta đánh số DFS cây first-parent để mỗi commit
có khoảng `[pre, post)`; khi đó `c'` là tổ tiên của `c` nếu
`pre(c') <= pre(c) < post(c')`. Mỗi delta trở thành hai sự kiện +delta tại `pre`
và -delta tại `post`, rồi cộng dồn bằng window của Spark.

Phần đánh số cây chỉ chạm bảng `commits` (3 cột) và chạy bằng Python thuần trên
driver; phần nặng (join + window trên `file_changes`) do Spark đảm nhiệm.
"""
    
from __future__ import annotations

import argparse
import json
import shutil
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from processing.cleaning import DEFAULT_INPUT_ROOT
from processing.path_rules import normalize_file_path
from processing.spark import PROJECT_ROOT, configure_console_encoding, create_spark_session


DEFAULT_LOC_ROOT = PROJECT_ROOT / "data" / "loc"

FOREST_SCHEMA = StructType(
    [
        StructField("repo", StringType(), False),
        StructField("commit_hash", StringType(), False),
        StructField("pre", LongType(), False),
        StructField("post", LongType(), False),
        StructField("loc_confident", BooleanType(), False),
    ]
)

LOC_SCHEMA = StructType(
    [
        StructField("repo", StringType(), False),
        StructField("commit_hash", StringType(), False),
        StructField("file_path", StringType(), False),
        StructField("loc_after", LongType(), True),
        StructField("loc_confident", BooleanType(), False),
    ]
)


class LocError(RuntimeError):
    """Lỗi dữ liệu/đồ thị khi tính loc."""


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


def _repo_dataset_files(repo_dir: Path, dataset: str) -> list[Path]:
    files = list(repo_dir.glob(f"year=*/week_start=*/{dataset}/*.parquet"))
    return sorted(files)


def read_repo_commits(spark: SparkSession, repo_dir: Path) -> DataFrame:
    """Đọc các cột tối thiểu của bảng commits cho một repo."""
    files = _repo_dataset_files(repo_dir, "commits")
    if not files:
        raise FileNotFoundError(f"Không có Parquet commits trong {repo_dir}")
    return spark.read.parquet(*[p.as_posix() for p in files]).select(
        "repo", "commit_hash", "parent_hashes"
    )


def read_repo_file_changes(spark: SparkSession, repo_dir: Path) -> DataFrame:
    """Đọc các cột tối thiểu của bảng file_changes cho một repo."""
    files = _repo_dataset_files(repo_dir, "file_changes")
    if not files:
        raise FileNotFoundError(f"Không có Parquet file_changes trong {repo_dir}")
    return spark.read.parquet(*[p.as_posix() for p in files]).select(
        "repo", "commit_hash", "file_path", "added_lines", "deleted_lines"
    )


def number_forest(
    repo: str,
    commit_rows: Iterable[tuple[str, str | None]],
) -> tuple[list[tuple[str, str, int, int, bool]], dict[str, Any]]:
    """Đánh số DFS cây first-parent.

    Trả về các hàng `(repo, commit_hash, pre, post, loc_confident)` và summary.
    """
    parents: dict[str, str | None] = {}
    duplicate_commits = 0
    for commit_hash, first_parent in commit_rows:
        if commit_hash in parents:
            duplicate_commits += 1
            continue
        parents[commit_hash] = first_parent

    if not parents:
        raise LocError(f"[{repo}] Bảng commits rỗng")

    known = set(parents)
    children: dict[str, list[str]] = defaultdict(list)
    roots: list[str] = []
    dangling_roots: list[str] = []

    for commit_hash, first_parent in parents.items():
        if first_parent is None:
            roots.append(commit_hash)
        elif first_parent not in known:
            roots.append(commit_hash)
            dangling_roots.append(commit_hash)
        else:
            children[first_parent].append(commit_hash)

    if not roots:
        raise LocError(f"[{repo}] Không tìm thấy root nào (có thể đồ thị bị cycle)")

    order: list[str] = []
    parent_of: dict[str, str] = {}
    root_of: dict[str, str] = {root: root for root in roots}
    visited: set[str] = set()
    stack = list(reversed(roots))

    while stack:
        node = stack.pop()
        if node in visited:
            raise LocError(f"[{repo}] Phát hiện node được duyệt hai lần: {node}")
        visited.add(node)
        order.append(node)
        for child in children.get(node, ()):
            if child in visited:
                raise LocError(f"[{repo}] Phát hiện cycle tại commit: {child}")
            parent_of[child] = node
            root_of[child] = root_of[node]
            stack.append(child)

    if len(visited) != len(parents):
        missing = next(iter(known - visited))
        raise LocError(
            f"[{repo}] Có {len(parents) - len(visited)} commit không nối được "
            f"về root, ví dụ {missing} (cycle hoặc dữ liệu hỏng)."
        )

    size: dict[str, int] = {node: 1 for node in order}
    for node in reversed(order):
        parent = parent_of.get(node)
        if parent is not None:
            size[parent] += size[node]

    dangling_set = set(dangling_roots)
    rows: list[tuple[str, str, int, int, bool]] = []
    for pre, node in enumerate(order):
        rows.append(
            (
                repo,
                node,
                pre,
                pre + size[node],
                root_of[node] not in dangling_set,
            )
        )

    summary = {
        "repo": repo,
        "commits": len(parents),
        "duplicate_commits": duplicate_commits,
        "roots": len(roots),
        "dangling_roots": len(dangling_roots),
        "dangling_samples": dangling_roots[:10],
    }
    return rows, summary


def build_forest_dataframe(
    spark: SparkSession,
    forest_rows: list[tuple[str, str, int, int, bool]],
    num_partitions: int,
) -> DataFrame:
    return spark.createDataFrame(
        forest_rows,
        schema=FOREST_SCHEMA,
    ).repartition(max(1, num_partitions))


def compute_loc_from_file_changes(
    fc: DataFrame,
    forest: DataFrame,
    broadcast_forest: bool = True,
) -> DataFrame:
    """Tính `loc_after` từ file_changes thô và bảng rừng đã đánh số."""
    normalized = normalize_file_path(fc)
    normalized = normalized.dropDuplicates(
        ["repo", "commit_hash", "file_path"]
    )
    normalized = normalized.filter(
        F.col("added_lines").isNotNull() & F.col("deleted_lines").isNotNull()
    )
    normalized = normalized.filter(
        ~(
            (F.col("added_lines") == 0)
            & (F.col("deleted_lines") == 0)
        )
    )
    normalized = normalized.withColumn(
        "delta",
        F.col("added_lines").cast("long") - F.col("deleted_lines").cast("long"),
    )

    forest_cols = forest.select(
        "commit_hash", "pre", "post", "loc_confident"
    )
    if broadcast_forest:
        joined = normalized.join(
            F.broadcast(forest_cols), on="commit_hash", how="left"
        )
    else:
        joined = normalized.join(forest_cols, on="commit_hash", how="left")

    missing = joined.filter(F.col("pre").isNull()).limit(1).count()
    if missing:
        sample = (
            joined.filter(F.col("pre").isNull())
            .select("commit_hash")
            .limit(5)
            .collect()
        )
        hashes = [row[0] for row in sample]
        raise LocError(
            "Có file_change không tìm thấy commit trong bảng rừng, ví dụ: "
            f"{hashes}"
        )

    start = joined.select(
        "repo",
        "file_path",
        F.col("pre").alias("pos"),
        F.col("delta").alias("delta"),
        "loc_confident",
        F.col("commit_hash").alias("commit_hash"),
        F.lit(1).cast("int").alias("kind"),
    )
    stop = joined.select(
        "repo",
        "file_path",
        F.col("post").alias("pos"),
        (-F.col("delta")).alias("delta"),
        "loc_confident",
        F.lit(None).cast("string").alias("commit_hash"),
        F.lit(0).cast("int").alias("kind"),
    )
    events = start.unionByName(stop)

    window = (
        Window.partitionBy("file_path")
        .orderBy("pos", "kind")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    windowed = events.withColumn("loc_after", F.sum("delta").over(window))

    return (
        windowed.filter(F.col("kind") == 1)
        .select(
            "repo",
            "commit_hash",
            "file_path",
            F.col("loc_after").cast("long").alias("loc_after"),
            "loc_confident",
        )
    )


def _prepare_partial_dir(loc_root: Path, repo_id: str) -> tuple[Path, Path]:
    partial = loc_root / "_partial" / f"repo={repo_id}"
    target = loc_root / f"repo={repo_id}"
    if partial.exists():
        shutil.rmtree(partial)
    partial.mkdir(parents=True, exist_ok=True)
    return partial, target


def _write_loc_output(
    loc: DataFrame,
    loc_root: Path,
    repo_id: str,
    shuffle_partitions: int,
    force: bool,
) -> None:
    partial, target = _prepare_partial_dir(loc_root, repo_id)
    if target.exists():
        if not force:
            shutil.rmtree(partial)
            raise FileExistsError(
                f"{target} đã tồn tại; dùng --force để ghi đè."
            )
        shutil.rmtree(target)

    # Ghi truc tiep theo partition san co cua window (partitionBy file_path):
    # tranh coalesce(8) don 200M+ dong vao 8 task (rat cham) va tranh
    # repartition (them mot shuffle lon khong can thiet).
    (
        loc.write.mode("overwrite")
        .option("compression", "zstd")
        .option("maxRecordsPerFile", 2_000_000)
        .parquet(str(partial))
    )
    (partial / "_SUCCESS").write_text("", encoding="utf-8")
    partial.replace(target)


def _check_free_space(min_free_gb: float) -> None:
    free_gb = shutil.disk_usage(PROJECT_ROOT).free / (1024**3)
    if free_gb < min_free_gb:
        raise LocError(
            f"Chỉ còn {free_gb:.1f} GB trống, dưới ngưỡng {min_free_gb:.1f} GB. "
            "Dừng để tránh làm hỏng pipeline/dữ liệu."
        )


def compute_repo_loc(
    spark: SparkSession,
    repo_dir: Path,
    loc_root: Path,
    shuffle_partitions: int,
    broadcast_forest: str = "auto",
    force: bool = False,
    min_free_gb: float = 8.0,
) -> dict[str, Any]:
    """Tính và ghi loc cho một repo. Trả về summary cho report."""
    repo_id = repo_dir.name.removeprefix("repo=")
    target = loc_root / f"repo={repo_id}"
    if target.exists() and (target / "_SUCCESS").is_file() and not force:
        return {"repo": repo_id, "status": "skipped"}

    _check_free_space(min_free_gb)
    started = time.monotonic()
    print(f"--- LOC {repo_id}: đọc commits ---", flush=True)

    commits = read_repo_commits(spark, repo_dir)
    first_parent = F.try_element_at(F.col("parent_hashes"), F.lit(1))
    commit_df = commits.select(
        "commit_hash", first_parent.alias("first_parent")
    ).dropDuplicates(["commit_hash"])

    commit_rows = [(row[0], row[1]) for row in commit_df.toLocalIterator()]
    del commit_df

    print(
        f"--- LOC {repo_id}: đánh số {len(commit_rows):,} commit ---",
        flush=True,
    )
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

    print(
        f"--- LOC {repo_id}: đọc file_changes và tính window "
        f"(broadcast={use_broadcast}) ---",
        flush=True,
    )
    fc = read_repo_file_changes(spark, repo_dir)
    loc = compute_loc_from_file_changes(
        fc, forest, broadcast_forest=use_broadcast
    )

    stats = loc.agg(
        F.count("*").alias("rows"),
        F.sum(F.when(F.col("loc_after") < 0, 1).otherwise(0)).alias(
            "negative"
        ),
        F.min("loc_after").alias("min_loc"),
        F.max("loc_after").alias("max_loc"),
        F.sum(F.when(~F.col("loc_confident"), 1).otherwise(0)).alias(
            "unconfident"
        ),
    ).first()

    rows = int(stats["rows"] or 0)
    negative = int(stats["negative"] or 0)
    if negative:
        print(
            f"[{repo_id}] CẢNH BÁO: {negative:,} hàng loc_after < 0",
            flush=True,
        )

    _write_loc_output(
        loc,
        loc_root,
        repo_id,
        shuffle_partitions=shuffle_partitions,
        force=force,
    )

    elapsed = round(time.monotonic() - started, 1)
    meta: dict[str, Any] = {
        "repo": repo_id,
        "status": "success",
        "loc_schema_version": 1,
        "source_schema_version": 1,
        "generated_at": _utc_now(),
        "parquet_dir": str(repo_dir),
        "loc_dir": str(target),
        "rows": rows,
        "negative": negative,
        "min_loc": stats["min_loc"],
        "max_loc": stats["max_loc"],
        "unconfident_rows": int(stats["unconfident"] or 0),
        "broadcast_forest": use_broadcast,
        "elapsed_seconds": elapsed,
        **forest_summary,
    }
    _write_json(loc_root / "_meta" / f"repo={repo_id}.json", meta)
    _append_run_meta(loc_root, meta)
    print(f"--- LOC {repo_id}: xong {rows:,} hàng trong {elapsed}s ---", flush=True)
    return meta


def _append_run_meta(loc_root: Path, meta: dict[str, Any]) -> None:
    run_path = loc_root / "_meta" / "run.json"
    payload: dict[str, Any] = {
        "loc_schema_version": 1,
        "source_schema_version": 1,
        "updated_at": _utc_now(),
        "repos": [],
    }
    if run_path.is_file():
        try:
            with run_path.open("r", encoding="utf-8") as handle:
                payload = json.load(handle)
        except (OSError, json.JSONDecodeError):
            pass
    repos = [
        item
        for item in payload.get("repos", [])
        if item.get("repo") != meta["repo"]
    ]
    repos.append(meta)
    payload["repos"] = sorted(repos, key=lambda item: item["repo"])
    payload["updated_at"] = _utc_now()
    payload["loc_schema_version"] = 1
    payload["source_schema_version"] = 1
    _write_json(run_path, payload)


def _repo_dirs(parquet_root: Path, selected: list[str]) -> list[Path]:
    dirs = sorted(p for p in parquet_root.glob("repo=*") if p.is_dir())
    if selected:
        targets = {
            name if name.startswith("repo=") else f"repo={name}"
            for name in selected
        }
        dirs = [p for p in dirs if p.name in targets]
    return dirs


def main() -> None:
    configure_console_encoding()
    parser = argparse.ArgumentParser(
        description="Tính loc_after cho Parquet first-parent"
    )
    parser.add_argument("--parquet-root", type=Path, default=DEFAULT_INPUT_ROOT)
    parser.add_argument("--loc-root", type=Path, default=DEFAULT_LOC_ROOT)
    parser.add_argument("--repo", action="append", default=[], help="Chọn repo=*")
    parser.add_argument("--driver-memory", default="4g")
    parser.add_argument(
        "--cores",
        type=int,
        default=0,
        help="Số lõi Spark dùng (0 = tất cả). Dùng khi chạy song song nhiều repo.",
    )
    parser.add_argument("--shuffle-partitions", type=int, default=16)
    parser.add_argument(
        "--broadcast-forest",
        choices=("auto", "true", "false"),
        default="auto",
    )
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--min-free-gb", type=float, default=8.0)
    args = parser.parse_args()

    args.loc_root.mkdir(parents=True, exist_ok=True)
    repo_dirs = _repo_dirs(args.parquet_root, args.repo)
    if not repo_dirs:
        raise SystemExit(f"Không tìm thấy repo=* trong {args.parquet_root}")

    master = "local[*]" if args.cores <= 0 else f"local[{args.cores}]"
    spark = create_spark_session(
        app_name="churn-loc",
        driver_memory=args.driver_memory,
        shuffle_partitions=args.shuffle_partitions,
        master=master,
    )
    failures: list[str] = []
    try:
        for repo_dir in repo_dirs:
            try:
                compute_repo_loc(
                    spark,
                    repo_dir,
                    args.loc_root,
                    shuffle_partitions=args.shuffle_partitions,
                    broadcast_forest=args.broadcast_forest,
                    force=args.force,
                    min_free_gb=args.min_free_gb,
                )
            except Exception as exc:  # noqa: BLE001 - tiếp tục repo khác theo yêu cầu
                repo_id = repo_dir.name.removeprefix("repo=")
                print(f"[{repo_id}] LỖI: {exc}", file=sys.stderr, flush=True)
                failures.append(repo_id)
    finally:
        spark.stop()

    if failures:
        raise SystemExit(
            "Các repo lỗi: " + ", ".join(sorted(failures))
        )


if __name__ == "__main__":
    main()

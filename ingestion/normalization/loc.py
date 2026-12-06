"""Tính ``loc_after`` theo first-parent, port từ ``processing/loc.py``.

Ý tưởng: với mỗi file, ``loc_after(c, f)`` là tổng delta của các commit nằm trên
đường first-parent từ gốc tới ``c``. Cây first-parent được đánh số DFS để mỗi
commit có khoảng ``[pre, post)``; mỗi delta thành hai sự kiện +delta tại ``pre``
và -delta tại ``post``, rồi cộng dồn theo ``file_path``.

Đánh số cây chạy bằng Python thuần trên driver (chỉ 2 cột); phần join/window
trên file_changes do Spark đảm nhiệm.
"""

from __future__ import annotations

from collections import defaultdict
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

from .paths import normalize_file_path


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


def number_forest(
    repo: str,
    commit_rows: Iterable[tuple[str, str | None]],
) -> tuple[list[tuple[str, str, int, int, bool]], dict[str, Any]]:
    """Đánh số DFS cây first-parent.

    Trả về các hàng ``(repo, commit_hash, pre, post, loc_confident)`` và summary.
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


def first_parent_rows(commits: DataFrame) -> list[tuple[str, str | None]]:
    """Trích ``(commit_hash, first_parent)`` từ bảng commits của parser."""
    first_parent = F.try_element_at(F.col("parent_hashes"), F.lit(1))
    commit_df = (
        commits.select("commit_hash", first_parent.alias("first_parent"))
        .dropDuplicates(["commit_hash"])
    )
    return [(row[0], row[1]) for row in commit_df.toLocalIterator()]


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
    """Tính ``loc_after`` từ file_changes thô và bảng rừng đã đánh số."""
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

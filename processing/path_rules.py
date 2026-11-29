"""Chuẩn hóa đường dẫn và quy tắc loại trừ đường dẫn dùng chung.

`loc.py` và `cleaning.py` phải dùng cùng một phép chuẩn hóa `file_path`; nếu
không, khóa join `(repo, commit_hash, file_path)` giữa hai bước sẽ lệch nhau.
"""

from __future__ import annotations

from functools import reduce
from operator import or_
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def normalize_file_path(df: DataFrame) -> DataFrame:
    """Chuẩn hóa cột `file_path`: trim, bỏ tiền tố ``./``, gộp ``//``."""
    normalized = F.regexp_replace(
        F.regexp_replace(F.trim(F.col("file_path")), r"^\./+", ""),
        r"/+",
        "/",
    )
    return df.withColumn("file_path", normalized)


def build_not_ignored_path_condition(rules: dict[str, Any]) -> F.Column:
    """Tạo điều kiện loại binary theo đuôi, thư mục sinh tự động và lockfile."""
    lower_path = F.lower(F.col("file_path"))
    path_segments = F.split(lower_path, "/")
    filename = F.element_at(path_segments, -1)

    cond = F.lit(True)

    ignored_dirs = [d.lower() for d in rules.get("ignored_directories", [])]
    if ignored_dirs:
        cond = cond & ~F.arrays_overlap(
            path_segments,
            F.array(*[F.lit(d) for d in ignored_dirs]),
        )

    ignored_files = [f.lower() for f in rules.get("ignored_filenames", [])]
    if ignored_files:
        cond = cond & ~filename.isin(ignored_files)

    ignored_suffixes = [
        s.lower()
        for s in (
            rules.get("ignored_suffixes", []) + rules.get("binary_extensions", [])
        )
    ]
    if ignored_suffixes:
        suffix_checks = [filename.endswith(suffix) for suffix in ignored_suffixes]
        cond = cond & ~reduce(or_, suffix_checks)

    return cond


def filter_ignored_paths(df: DataFrame, rules: dict[str, Any]) -> DataFrame:
    """Lọc các hàng có `file_path` thuộc danh sách loại trừ."""
    return df.filter(build_not_ignored_path_condition(rules))

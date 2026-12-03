"""Kiểm chứng độc lập metrics bằng Python/pyarrow trên một repo nhỏ.

Script đọc cleaned Parquet và metrics Parquet, tính lại churn/entropy bằng
pandas (không dùng Spark), rồi so sánh từng khóa. Dùng cho repo sqlite_sqlite
để có kiểm chứng độc lập với pipeline Spark.
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds

from processing.spark import PROJECT_ROOT

DEFAULT_CLEANED_ROOT = PROJECT_ROOT / "data" / "cleaned" / "file_changes"
DEFAULT_METRICS_ROOT = PROJECT_ROOT / "data" / "metrics"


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


def _read_cleaned(repo: str, root: Path) -> pd.DataFrame:
    dataset = ds.dataset(str(root), format="parquet", partitioning="hive")
    table = dataset.to_table(
        columns=[
            "commit_hash",
            "file_path",
            "author_date",
            "author_email",
            "added_lines",
            "deleted_lines",
            "loc_after",
            "week_start",
        ],
        filter=ds.field("repo") == repo,
    )
    for name in ("added_lines", "deleted_lines"):
        index = table.schema.get_field_index(name)
        table = table.set_column(
            index, name, table.column(name).cast(pa.int64())
        )
    df = table.to_pandas()
    df["week_start"] = pd.to_datetime(df["week_start"]).dt.date
    return df


def _read_metrics(repo: str, root: Path, dataset: str, columns: list[str]) -> pd.DataFrame:
    path = root / dataset
    dataset_obj = ds.dataset(str(path), format="parquet", partitioning="hive")
    table = dataset_obj.to_table(
        columns=columns, filter=ds.field("repo") == repo
    )
    df = table.to_pandas()
    df["week_start"] = pd.to_datetime(df["week_start"]).dt.date
    return df


def compute_python_metrics(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Tính file_week và entropy bằng pandas từ dữ liệu cleaned."""
    deduped = df.drop_duplicates(
        ["commit_hash", "file_path"], keep="first"
    ).copy()
    deduped["churn"] = (
        deduped["added_lines"].astype("int64")
        + deduped["deleted_lines"].astype("int64")
    )
    deduped = deduped.sort_values(
        ["author_date", "commit_hash"], kind="mergesort"
    )

    file_week = (
        deduped.groupby(["week_start", "file_path"], sort=True)
        .agg(
            churn_abs=("churn", "sum"),
            churn_count=("churn", "size"),
            n_authors=("author_email", "nunique"),
            loc_after_week_end=("loc_after", "last"),
            last_commit_hash=("commit_hash", "last"),
        )
        .reset_index()
    )
    loc = pd.to_numeric(file_week["loc_after_week_end"], errors="coerce")
    file_week["loc_valid"] = loc.notna() & (loc >= 0)
    file_week["churn_rel"] = np.where(
        file_week["loc_valid"] & (loc > 0),
        file_week["churn_abs"] / loc,
        np.nan,
    )

    weeks = file_week[["week_start"]].drop_duplicates()
    positive = file_week[file_week["churn_abs"] > 0]
    totals = (
        positive.groupby("week_start")
        .agg(
            n_files=("churn_abs", "size"),
            total_churn=("churn_abs", "sum"),
        )
        .reset_index()
    )
    with_totals = positive.merge(totals, on="week_start", how="inner")
    p = with_totals["churn_abs"] / with_totals["total_churn"]
    with_totals["entropy_contrib"] = -p * np.log2(p)
    raw = (
        with_totals.groupby("week_start")["entropy_contrib"]
        .sum()
        .rename("entropy_raw")
        .reset_index()
    )
    entropy = (
        weeks.merge(totals, on="week_start", how="left")
        .merge(raw, on="week_start", how="left")
    )
    entropy["n_files"] = entropy["n_files"].fillna(0).astype("int64")
    entropy["total_churn"] = (
        entropy["total_churn"].fillna(0).astype("int64")
    )
    entropy["entropy_norm"] = np.nan
    single = entropy["n_files"] == 1
    multi = entropy["n_files"] > 1
    entropy.loc[single, "entropy_norm"] = 0.0
    entropy.loc[multi, "entropy_norm"] = (
        entropy.loc[multi, "entropy_raw"]
        / np.log2(entropy.loc[multi, "n_files"])
    )
    entropy.loc[entropy["n_files"] == 0, "entropy_raw"] = np.nan

    file_week = file_week.merge(
        with_totals[["week_start", "file_path", "entropy_contrib"]],
        on=["week_start", "file_path"],
        how="left",
    )
    return file_week, entropy


def _compare(
    python_df: pd.DataFrame,
    spark_df: pd.DataFrame,
    keys: list[str],
    numeric: dict[str, float],
    exact: list[str],
) -> dict[str, Any]:
    merged = python_df.merge(
        spark_df,
        on=keys,
        how="outer",
        suffixes=("_py", "_spark"),
        indicator=True,
    )
    missing_python = int((merged["_merge"] == "right_only").sum())
    missing_spark = int((merged["_merge"] == "left_only").sum())
    both = merged[merged["_merge"] == "both"]
    details: dict[str, Any] = {}
    total_mismatch = missing_python + missing_spark
    for column, tolerance in numeric.items():
        left = pd.to_numeric(both[f"{column}_py"], errors="coerce")
        right = pd.to_numeric(both[f"{column}_spark"], errors="coerce")
        equal = np.isclose(
            left.to_numpy(dtype="float64"),
            right.to_numpy(dtype="float64"),
            rtol=0.0,
            atol=tolerance,
            equal_nan=True,
        )
        mismatch = int((~equal).sum())
        diff = np.abs(left - right)
        details[column] = {
            "mismatches": mismatch,
            "max_abs_diff": float(np.nanmax(diff)) if diff.notna().any() else 0.0,
        }
        total_mismatch += mismatch
    for column in exact:
        left = both[f"{column}_py"].astype("object")
        right = both[f"{column}_spark"].astype("object")
        equal = [
            (pd.isna(a) and pd.isna(b)) or (a == b)
            for a, b in zip(left, right)
        ]
        mismatch = int(len(equal) - sum(equal))
        details[column] = {"mismatches": mismatch}
        total_mismatch += mismatch
    return {
        "python_rows": int(len(python_df)),
        "spark_rows": int(len(spark_df)),
        "missing_in_spark": missing_python,
        "missing_in_python": missing_spark,
        "total_mismatches": total_mismatch,
        "columns": details,
        "passed": total_mismatch == 0,
    }


def verify(repo: str, cleaned_root: Path, metrics_root: Path) -> dict[str, Any]:
    cleaned = _read_cleaned(repo, cleaned_root)
    python_file_week, python_entropy = compute_python_metrics(cleaned)

    spark_file_week = _read_metrics(
        repo,
        metrics_root,
        "file_week",
        [
            "week_start",
            "file_path",
            "churn_abs",
            "churn_rel",
            "churn_count",
            "n_authors",
            "loc_after_week_end",
            "loc_valid",
            "last_commit_hash",
            "entropy_contrib",
        ],
    )
    spark_entropy = _read_metrics(
        repo,
        metrics_root,
        "repo_week_entropy",
        [
            "week_start",
            "n_files",
            "total_churn",
            "entropy_raw",
            "entropy_norm",
        ],
    )

    file_week_check = _compare(
        python_file_week,
        spark_file_week,
        keys=["week_start", "file_path"],
        numeric={
            "churn_abs": 0.0,
            "churn_rel": 1e-9,
            "churn_count": 0.0,
            "n_authors": 0.0,
            "loc_after_week_end": 0.0,
            "entropy_contrib": 1e-9,
        },
        exact=["loc_valid", "last_commit_hash"],
    )
    entropy_check = _compare(
        python_entropy,
        spark_entropy,
        keys=["week_start"],
        numeric={
            "n_files": 0.0,
            "total_churn": 0.0,
            "entropy_raw": 1e-9,
            "entropy_norm": 1e-9,
        },
        exact=[],
    )
    passed = bool(file_week_check["passed"] and entropy_check["passed"])
    return {
        "repo": repo,
        "verified_at": _utc_now(),
        "cleaned_rows": int(len(cleaned)),
        "file_week": file_week_check,
        "entropy": entropy_check,
        "passed": passed,
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Kiểm chứng metrics Spark bằng pandas/pyarrow"
    )
    parser.add_argument("--repo", default="sqlite_sqlite")
    parser.add_argument(
        "--cleaned-root", type=Path, default=DEFAULT_CLEANED_ROOT
    )
    parser.add_argument(
        "--metrics-root", type=Path, default=DEFAULT_METRICS_ROOT
    )
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args()

    result = verify(args.repo, args.cleaned_root, args.metrics_root)
    output = args.output or (
        args.metrics_root / "_meta" / f"verify_{args.repo}.json"
    )
    _write_json(output, result)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    if not result["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()

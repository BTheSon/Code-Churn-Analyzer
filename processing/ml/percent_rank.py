"""Hàm percent-rank dùng chung cho ML-02 (training dataset) và ML-04 (inference).

Quy tắc theo DEC-27:
- Xếp hạng theo nhóm (mặc định ``("repo", "week_start")``) trên các giá trị ``NOT NULL``.
- Giá trị ``NULL`` giữ ``*_pr = NULL``.
- Nhóm có ``N_valid <= 1`` giá trị hợp lệ trả về ``0.0``.
- ``tie_policy`` mặc định ``"average"`` (hỗ trợ ``"average" | "min" | "max"``).
"""

from __future__ import annotations

from typing import Sequence

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

RISK_FEATURES: tuple[str, ...] = (
    "churn_rel",
    "churn_count",
    "entropy_contrib",
    "n_authors",
    "recent_bugfix_frequency",
)
RISK_FEATURE_PR_COLUMNS: tuple[str, ...] = tuple(f"{col}_pr" for col in RISK_FEATURES)
TIE_POLICIES: tuple[str, ...] = ("average", "min", "max")


def apply_percent_rank(
    df: DataFrame,
    feature_cols: Sequence[str] = RISK_FEATURES,
    group_cols: Sequence[str] = ("repo", "week_start"),
    tie_policy: str = "average",
) -> DataFrame:
    """Tính cột ``<feature>_pr`` bằng Spark Window (không collect)."""

    if tie_policy not in TIE_POLICIES:
        raise ValueError(
            f"tie_policy không hợp lệ: {tie_policy!r}; phải thuộc {TIE_POLICIES}"
        )
    if not group_cols:
        raise ValueError("group_cols không được rỗng")

    result = df
    part_w = Window.partitionBy(*group_cols)

    for feat in feature_cols:
        if feat not in result.columns:
            raise ValueError(f"Thiếu cột đặc trưng để tính percent_rank: {feat!r}")

        ord_w = Window.partitionBy(*group_cols).orderBy(F.col(feat).asc_nulls_last())
        tie_w = Window.partitionBy(*group_cols, F.col(feat))

        n_valid = F.count(F.col(feat)).over(part_w).cast("double")
        min_r = F.rank().over(ord_w).cast("double")
        tie_cnt = F.count(F.lit(1)).over(tie_w).cast("double")

        if tie_policy == "average":
            eff_r = min_r + (tie_cnt - F.lit(1.0)) / F.lit(2.0)
        elif tie_policy == "min":
            eff_r = min_r
        else:
            eff_r = min_r + tie_cnt - F.lit(1.0)

        pr_expr = (
            F.when(F.col(feat).isNull(), F.lit(None).cast("double"))
            .when(n_valid <= F.lit(1.0), F.lit(0.0))
            .otherwise((eff_r - F.lit(1.0)) / (n_valid - F.lit(1.0)))
        )
        result = result.withColumn(f"{feat}_pr", pr_expr)

    return result

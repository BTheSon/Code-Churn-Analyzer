"""Unit test cho apply_percent_rank (DEC-27)."""

from __future__ import annotations

from datetime import date

import pytest

from processing.ml.percent_rank import apply_percent_rank
from processing.spark import PROJECT_ROOT, create_spark_session


@pytest.fixture(scope="module")
def spark():
    session = create_spark_session(
        app_name="test-ml02-percent-rank",
        driver_memory="1g",
        shuffle_partitions=2,
        master="local[2]",
        local_dir=PROJECT_ROOT / "data" / "_spark_tmp_test_ml_pr",
        warehouse_dir=PROJECT_ROOT / "data" / "_spark_warehouse_test_ml_pr",
    )
    yield session
    session.stop()


def test_percent_rank_ties_nulls_and_single_item(spark) -> None:
    w1 = date(2026, 1, 5)
    w2 = date(2026, 1, 12)
    rows = [
        # Nhóm (r1, w1): [10, 20, 20, 40] + 1 NULL
        {"repo": "r1", "week_start": w1, "file_path": "f1", "x": 10.0},
        {"repo": "r1", "week_start": w1, "file_path": "f2", "x": 20.0},
        {"repo": "r1", "week_start": w1, "file_path": "f3", "x": 20.0},
        {"repo": "r1", "week_start": w1, "file_path": "f4", "x": 40.0},
        {"repo": "r1", "week_start": w1, "file_path": "f5", "x": None},
        # Nhóm (r1, w2): N=1 -> 0.0
        {"repo": "r1", "week_start": w2, "file_path": "f1", "x": 99.0},
        # Nhóm (r2, w1): toàn bộ bằng nhau [5, 5, 5] -> average rank = 2.0 -> 0.5
        {"repo": "r2", "week_start": w1, "file_path": "a", "x": 5.0},
        {"repo": "r2", "week_start": w1, "file_path": "b", "x": 5.0},
        {"repo": "r2", "week_start": w1, "file_path": "c", "x": 5.0},
    ]
    df = spark.createDataFrame(rows)

    avg_res = {
        (r["repo"], r["week_start"], r["file_path"]): r["x_pr"]
        for r in apply_percent_rank(df, feature_cols=("x",), tie_policy="average").collect()
    }
    assert avg_res[("r1", w1, "f1")] == pytest.approx(0.0)
    assert avg_res[("r1", w1, "f2")] == pytest.approx(0.5)
    assert avg_res[("r1", w1, "f3")] == pytest.approx(0.5)
    assert avg_res[("r1", w1, "f4")] == pytest.approx(1.0)
    assert avg_res[("r1", w1, "f5")] is None
    assert avg_res[("r1", w2, "f1")] == pytest.approx(0.0)
    assert avg_res[("r2", w1, "a")] == pytest.approx(0.5)
    assert avg_res[("r2", w1, "b")] == pytest.approx(0.5)
    assert avg_res[("r2", w1, "c")] == pytest.approx(0.5)

    min_res = {
        (r["repo"], r["week_start"], r["file_path"]): r["x_pr"]
        for r in apply_percent_rank(df, feature_cols=("x",), tie_policy="min").collect()
    }
    assert min_res[("r1", w1, "f2")] == pytest.approx(1.0 / 3.0)
    assert min_res[("r1", w1, "f3")] == pytest.approx(1.0 / 3.0)

    max_res = {
        (r["repo"], r["week_start"], r["file_path"]): r["x_pr"]
        for r in apply_percent_rank(df, feature_cols=("x",), tie_policy="max").collect()
    }
    assert max_res[("r1", w1, "f2")] == pytest.approx(2.0 / 3.0)
    assert max_res[("r1", w1, "f3")] == pytest.approx(2.0 / 3.0)

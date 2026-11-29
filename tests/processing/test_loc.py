"""Unit tests cho phép tính `loc_after` first-parent (FR-04)."""

from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from processing.loc import (
    FOREST_SCHEMA,
    LocError,
    build_forest_dataframe,
    compute_loc_from_file_changes,
    number_forest,
)
from processing.spark import create_spark_session


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = create_spark_session(
        app_name="test-loc",
        driver_memory="1g",
        shuffle_partitions=2,
        master="local[2]",
        local_dir=Path("data/_spark_tmp_test_loc"),
        warehouse_dir=Path("data/_spark_warehouse_test_loc"),
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


FILE_CHANGES_SCHEMA = StructType(
    [
        StructField("repo", StringType(), False),
        StructField("commit_hash", StringType(), False),
        StructField("file_path", StringType(), False),
        StructField("added_lines", LongType(), True),
        StructField("deleted_lines", LongType(), True),
        StructField("loc_after", LongType(), True),
    ]
)


def _forest_rows():
    return number_forest(
        "sqlite_sqlite",
        [
            ("c1", None),
            ("c2", "c1"),
            ("c3", "c1"),
            ("c4", "c2"),
        ],
    )


def test_number_forest_first_parent_intervals() -> None:
    rows, summary = _forest_rows()
    by_commit = {row[1]: row for row in rows}

    assert summary["commits"] == 4
    assert summary["roots"] == 1
    assert summary["dangling_roots"] == 0

    c1 = by_commit["c1"]
    c2 = by_commit["c2"]
    c3 = by_commit["c3"]
    c4 = by_commit["c4"]

    assert (c1[2], c1[3]) == (0, 4)
    assert (c3[2], c3[3]) == (1, 2)
    assert (c2[2], c2[3]) == (2, 4)
    assert (c4[2], c4[3]) == (3, 4)
    # Mọi commit đều nằm trong khoảng của c1 nhưng ngoài khoảng của c3.
    for row in rows:
        pre, post = row[2], row[3]
        assert c1[2] <= pre < c1[3]
        if row[1] != "c3":
            assert not (c3[2] <= pre < c3[3])
        assert row[4] is True


def test_number_forest_marks_dangling_root_unconfident() -> None:
    rows, summary = number_forest(
        "sqlite_sqlite",
        [
            ("root", None),
            ("child", "root"),
            ("orphan", "missing-parent"),
        ],
    )
    by_commit = {row[1]: row for row in rows}

    assert summary["dangling_roots"] == 1
    assert summary["dangling_samples"] == ["orphan"]
    assert by_commit["root"][4] is True
    assert by_commit["child"][4] is True
    assert by_commit["orphan"][4] is False


def test_number_forest_rejects_cycle() -> None:
    # a -> b -> a: không có root, phải báo lỗi thay vì treo.
    with pytest.raises(LocError):
        number_forest("sqlite_sqlite", [("a", "b"), ("b", "a")])


def test_compute_loc_after_first_parent_chain(spark: SparkSession) -> None:
    forest_rows, _ = _forest_rows()
    forest = build_forest_dataframe(spark, forest_rows, num_partitions=2)

    fc_rows = [
        # c1: thêm a.c, tạo b.txt; binary và 0/0 phải bị bỏ qua
        ("sqlite_sqlite", "c1", "./src//a.c", 10, 0, None),
        ("sqlite_sqlite", "c1", "b.txt", 5, 0, None),
        ("sqlite_sqlite", "c1", "assets/logo.png", None, None, None),
        ("sqlite_sqlite", "c1", "scripts/run.sh", 0, 0, None),
        # c2: sửa a.c, xóa bớt b.txt; c3 là nhánh con khác của c1
        ("sqlite_sqlite", "c2", "src/a.c", 5, 2, None),
        ("sqlite_sqlite", "c2", "b.txt", 0, 3, None),
        ("sqlite_sqlite", "c3", "src/a.c", 0, 4, None),
        ("sqlite_sqlite", "c3", "b.txt", 0, 2, None),
    ]
    fc = spark.createDataFrame(fc_rows, schema=FILE_CHANGES_SCHEMA)

    result = compute_loc_from_file_changes(fc, forest)
    rows = {
        (row["commit_hash"], row["file_path"]): row
        for row in result.collect()
    }

    # Không còn hàng binary / 0-churn / path trùng.
    assert len(rows) == 6
    assert ("c1", "assets/logo.png") not in rows
    assert ("c1", "scripts/run.sh") not in rows
    assert ("c1", "src/a.c") in rows

    # a.c: c1 +10, c2 +5-2, c3 0-4. c3 là nhánh con của c1 nên không thấy c2.
    assert rows[("c1", "src/a.c")]["loc_after"] == 10
    assert rows[("c2", "src/a.c")]["loc_after"] == 13
    assert rows[("c3", "src/a.c")]["loc_after"] == 6

    # b.txt: c1 +5, c2 -3, c3 -2.
    assert rows[("c1", "b.txt")]["loc_after"] == 5
    assert rows[("c2", "b.txt")]["loc_after"] == 2
    assert rows[("c3", "b.txt")]["loc_after"] == 3

    assert all(row["loc_confident"] is True for row in rows.values())


def test_compute_loc_after_deletion_reaches_zero(spark: SparkSession) -> None:
    rows, _ = number_forest("sqlite_sqlite", [("c1", None), ("c2", "c1"), ("c3", "c2")])
    forest = build_forest_dataframe(spark, rows, num_partitions=2)

    fc_rows = [
        ("sqlite_sqlite", "c1", "gone.c", 10, 0, None),
        ("sqlite_sqlite", "c2", "gone.c", 0, 4, None),
        ("sqlite_sqlite", "c3", "gone.c", 0, 6, None),
    ]
    fc = spark.createDataFrame(fc_rows, schema=FILE_CHANGES_SCHEMA)

    result = {
        row["commit_hash"]: row["loc_after"]
        for row in compute_loc_from_file_changes(fc, forest).collect()
    }
    assert result == {"c1": 10, "c2": 6, "c3": 0}


def test_compute_loc_after_detects_missing_commit(spark: SparkSession) -> None:
    rows, _ = number_forest("sqlite_sqlite", [("c1", None)])
    forest = build_forest_dataframe(spark, rows, num_partitions=1)

    fc = spark.createDataFrame(
        [("sqlite_sqlite", "unknown", "x.c", 1, 0, None)],
        schema=FILE_CHANGES_SCHEMA,
    )
    with pytest.raises(LocError, match="không tìm thấy commit"):
        compute_loc_from_file_changes(fc, forest)


def test_forest_schema_is_stable() -> None:
    assert [field.name for field in FOREST_SCHEMA.fields] == [
        "repo",
        "commit_hash",
        "pre",
        "post",
        "loc_confident",
    ]
    assert FOREST_SCHEMA.fields[4].dataType == BooleanType()

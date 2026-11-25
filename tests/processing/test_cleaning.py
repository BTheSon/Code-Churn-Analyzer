"""Unit tests cho module làm sạch dữ liệu PySpark (TC-01, FR-04, FR-06)."""

import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from processing.cleaning import clean_dataset, load_cleaning_rules


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    session = (
        SparkSession.builder.appName("test-cleaning")
        .master("local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def _utc(year: int, month: int, day: int) -> datetime:
    return datetime(year, month, day, 12, 0, 0, tzinfo=timezone.utc)


COMMITS_SCHEMA = StructType(
    [
        StructField("repo", StringType(), False),
        StructField("commit_hash", StringType(), False),
        StructField("parent_hashes", ArrayType(StringType()), False),
        StructField("author_date", TimestampType(), False),
        StructField("author_name", StringType(), False),
        StructField("author_email", StringType(), False),
        StructField("subject", StringType(), False),
        StructField("body", StringType(), False),
        StructField("year", IntegerType(), False),
        StructField("week_start", StringType(), False),
    ]
)

FILE_CHANGES_SCHEMA = StructType(
    [
        StructField("repo", StringType(), False),
        StructField("commit_hash", StringType(), False),
        StructField("file_path", StringType(), False),
        StructField("author_date", TimestampType(), False),
        StructField("author_name", StringType(), False),
        StructField("author_email", StringType(), False),
        StructField("added_lines", LongType(), True),
        StructField("deleted_lines", LongType(), True),
        StructField("loc_after", LongType(), True),
        StructField("is_bugfix", BooleanType(), True),
        StructField("churn_type", StringType(), True),
        StructField("schema_version", IntegerType(), False),
        StructField("updated_at", TimestampType(), False),
        StructField("year", IntegerType(), False),
        StructField("week_start", StringType(), False),
    ]
)


def test_clean_dataset_filters_noise_and_normalizes(spark: SparkSession) -> None:
    rules = load_cleaning_rules()
    ref_time = _utc(2026, 11, 25)
    now = _utc(2026, 11, 25)

    commits_rows = [
        # c1: hợp lệ (trước 2005 nhưng sau 1990 -> giữ lại)
        ("sqlite_sqlite", "c1", ["p0"], _utc(2000, 5, 1), " Alice ", "Alice@Example.COM ", "fix bug", "", 2000, "2000-05-01"),
        # c1 trùng lặp
        ("sqlite_sqlite", "c1", ["p0"], _utc(2000, 5, 1), " Alice ", "Alice@Example.COM ", "fix bug", "", 2000, "2000-05-01"),
        # c2: tài khoản bot
        ("sqlite_sqlite", "c2", ["c1"], _utc(2024, 1, 8), "dependabot[bot]", "49699333+dependabot[bot]@users.noreply.github.com", "bump", "", 2024, "2024-01-08"),
        # c3: outlier quá khứ 1970
        ("sqlite_sqlite", "c3", [], _utc(1970, 1, 1), "Bob", "bob@example.com", "init", "", 1969, "1969-12-29"),
        # c4: outlier tương lai 2037
        ("sqlite_sqlite", "c4", ["c1"], _utc(2037, 4, 25), "Bob", "bob@example.com", "future", "", 2037, "2037-04-20"),
        # c5: merge commit (2 parents) -> bị guard loại
        ("sqlite_sqlite", "c5", ["c1", "c2"], _utc(2024, 2, 5), "Bob", "bob@example.com", "merge", "", 2024, "2024-02-05"),
        # c6: commit bình thường nhưng toàn bộ file_changes đều bị lọc -> thành empty commit -> bị loại
        ("sqlite_sqlite", "c6", ["c1"], _utc(2024, 3, 4), "Bob", "bob@example.com", "update lockfile", "", 2024, "2024-03-04"),
    ]

    fc_rows = [
        # c1 - file code hợp lệ (có ./ và // để kiểm tra chuẩn hóa path)
        ("sqlite_sqlite", "c1", "./src//main.c", _utc(2000, 5, 1), " Alice ", "Alice@Example.COM ", 10, 2, None, None, None, 1, now, 2000, "2000-05-01"),
        # c1 - trùng khóa
        ("sqlite_sqlite", "c1", "src/main.c", _utc(2000, 5, 1), " Alice ", "Alice@Example.COM ", 10, 2, None, None, None, 1, now, 2000, "2000-05-01"),
        # c1 - binary (NULL lines) -> loại
        ("sqlite_sqlite", "c1", "assets/logo.png", _utc(2000, 5, 1), "Alice", "alice@example.com", None, None, None, None, None, 1, now, 2000, "2000-05-01"),
        # c1 - zero-churn (0/0) -> loại
        ("sqlite_sqlite", "c1", "scripts/run.sh", _utc(2000, 5, 1), "Alice", "alice@example.com", 0, 0, None, None, None, 1, now, 2000, "2000-05-01"),
        # c1 - node_modules & minified -> loại
        ("sqlite_sqlite", "c1", "web/node_modules/pkg/index.js", _utc(2000, 5, 1), "Alice", "alice@example.com", 500, 0, None, None, None, 1, now, 2000, "2000-05-01"),
        ("sqlite_sqlite", "c1", "web/dist/app.min.js", _utc(2000, 5, 1), "Alice", "alice@example.com", 1000, 0, None, None, None, 1, now, 2000, "2000-05-01"),
        # c2 - bot -> loại
        ("sqlite_sqlite", "c2", "src/app.py", _utc(2024, 1, 8), "dependabot[bot]", "49699333+dependabot[bot]@users.noreply.github.com", 2, 2, None, None, None, 1, now, 2024, "2024-01-08"),
        # c3 - outlier 1970 -> loại
        ("sqlite_sqlite", "c3", "src/init.c", _utc(1970, 1, 1), "Bob", "bob@example.com", 10, 0, None, None, None, 1, now, 1969, "1969-12-29"),
        # c4 - outlier 2037 -> loại
        ("sqlite_sqlite", "c4", "src/future.c", _utc(2037, 4, 25), "Bob", "bob@example.com", 10, 0, None, None, None, 1, now, 2037, "2037-04-20"),
        # c6 - chỉ sửa package-lock.json -> loại -> khiến c6 rỗng
        ("sqlite_sqlite", "c6", "package-lock.json", _utc(2024, 3, 4), "Bob", "bob@example.com", 200, 150, None, None, None, 1, now, 2024, "2024-03-04"),
    ]

    df_commits = spark.createDataFrame(commits_rows, schema=COMMITS_SCHEMA)
    df_fc = spark.createDataFrame(fc_rows, schema=FILE_CHANGES_SCHEMA)

    clean_c, clean_fc = clean_dataset(df_commits, df_fc, rules, reference_time=ref_time)

    fc_result = clean_fc.collect()
    c_result = clean_c.collect()

    assert len(fc_result) == 1
    assert fc_result[0]["commit_hash"] == "c1"
    assert fc_result[0]["file_path"] == "src/main.c"
    assert fc_result[0]["author_email"] == "alice@example.com"
    assert fc_result[0]["author_name"] == "Alice"

    assert len(c_result) == 1
    assert c_result[0]["commit_hash"] == "c1"
    assert c_result[0]["author_email"] == "alice@example.com"


def test_clean_dataset_parquet_roundtrip(spark: SparkSession, tmp_path: Path) -> None:
    rules = load_cleaning_rules()
    ref_time = _utc(2026, 11, 25)
    now = _utc(2026, 11, 25)

    commits_rows = [
        ("sqlite_sqlite", "c1", ["p0"], _utc(2024, 5, 6), "Dev", "dev@sqlite.org", "feat", "", 2024, "2024-05-06"),
    ]
    fc_rows = [
        ("sqlite_sqlite", "c1", "src/btree.c", _utc(2024, 5, 6), "Dev", "dev@sqlite.org", 15, 3, None, None, None, 1, now, 2024, "2024-05-06"),
    ]

    df_c = spark.createDataFrame(commits_rows, schema=COMMITS_SCHEMA)
    df_fc = spark.createDataFrame(fc_rows, schema=FILE_CHANGES_SCHEMA)
    clean_c, clean_fc = clean_dataset(df_c, df_fc, rules, reference_time=ref_time)

    out_dir = tmp_path / "data đã clean"
    clean_c.write.mode("overwrite").partitionBy("repo", "year", "week_start").parquet(str(out_dir / "commits"))
    clean_fc.write.mode("overwrite").partitionBy("repo", "year", "week_start").parquet(str(out_dir / "file_changes"))

    reloaded_c = spark.read.parquet(str(out_dir / "commits"))
    reloaded_fc = spark.read.parquet(str(out_dir / "file_changes"))
    assert reloaded_c.count() == 1
    assert reloaded_fc.count() == 1

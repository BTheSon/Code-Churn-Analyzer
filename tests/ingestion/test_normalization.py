"""Test chuẩn hóa ingestion: LOC, cleaning, pipeline và feed contract."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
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

from ingestion.normalization import cli
from ingestion.normalization.cleaning import (
    clean_dataset,
    filter_counts,
    load_cleaning_rules,
)
from ingestion.normalization.feed import (
    load_normalized_commits,
    load_normalized_file_changes,
)
from ingestion.normalization.loc import (
    build_forest_dataframe,
    compute_loc_from_file_changes,
    number_forest,
)
from ingestion.normalization.pipeline import normalize_repository
from ingestion.normalization.spark import create_spark_session, PROJECT_ROOT


pytestmark = pytest.mark.usefixtures("spark")


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = create_spark_session(
        app_name="test-ingestion-normalization",
        driver_memory="1g",
        shuffle_partitions=2,
        master="local[2]",
        local_dir=PROJECT_ROOT / "data" / "_spark_tmp_test_ingestion_norm",
        warehouse_dir=PROJECT_ROOT / "data" / "_spark_warehouse_test_ingestion_norm",
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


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
    ]
)

REPO_ID = "acme_fixture"
REFERENCE = datetime(2026, 12, 6, tzinfo=timezone.utc)


def _utc(year: int, month: int, day: int) -> datetime:
    return datetime(year, month, day, 12, 0, 0, tzinfo=timezone.utc)


def _sample_commits() -> list[tuple]:
    return [
        (REPO_ID, "c1", [], _utc(2024, 5, 6), " Alice ", "Alice@Example.COM ", "init", ""),
        (REPO_ID, "c2", ["c1"], _utc(2024, 5, 7), "Bob", "bob@example.com", "fix bug", ""),
        (REPO_ID, "c3", ["c2", "other"], _utc(2024, 5, 8), "Bob", "bob@example.com", "merge", ""),
        (
            REPO_ID,
            "c4",
            ["c2"],
            _utc(2024, 5, 13),
            "dependabot[bot]",
            "dependabot@example.com",
            "bump",
            "",
        ),
        (REPO_ID, "c5", ["c2"], _utc(1970, 1, 1), "Old", "old@example.com", "old", ""),
    ]


def _sample_file_changes() -> list[tuple]:
    now = REFERENCE
    return [
        (REPO_ID, "c1", "./src//a.c", _utc(2024, 5, 6), " Alice ", "Alice@Example.COM ", 10, 0, None, None, None, 1, now),
        (REPO_ID, "c1", "src/a.c", _utc(2024, 5, 6), " Alice ", "Alice@Example.COM ", 10, 0, None, None, None, 1, now),
        (REPO_ID, "c1", "package-lock.json", _utc(2024, 5, 6), "Alice", "alice@example.com", 5, 0, None, None, None, 1, now),
        (REPO_ID, "c1", "assets/logo.png", _utc(2024, 5, 6), "Alice", "alice@example.com", None, None, None, None, None, 1, now),
        (REPO_ID, "c1", "scripts/run.sh", _utc(2024, 5, 6), "Alice", "alice@example.com", 0, 0, None, None, None, 1, now),
        (REPO_ID, "c2", "src/a.c", _utc(2024, 5, 7), "Bob", "bob@example.com", 5, 2, None, None, None, 1, now),
        (REPO_ID, "c2", "b.txt", _utc(2024, 5, 7), "Bob", "bob@example.com", 3, 0, None, None, None, 1, now),
        (REPO_ID, "c3", "src/merge.c", _utc(2024, 5, 8), "Bob", "bob@example.com", 1, 0, None, None, None, 1, now),
        (REPO_ID, "c4", "src/bot.py", _utc(2024, 5, 13), "dependabot[bot]", "dependabot@example.com", 2, 0, None, None, None, 1, now),
        (REPO_ID, "c5", "src/old.c", _utc(1970, 1, 1), "Old", "old@example.com", 1, 0, None, None, None, 1, now),
    ]


def _week_partition(moment: datetime) -> tuple[int, str]:
    monday = moment - timedelta(days=moment.weekday())
    return monday.year, monday.date().isoformat()


def _write_parser_dataset(
    spark: SparkSession,
    root: Path,
    commits_rows: list[tuple],
    file_changes_rows: list[tuple],
) -> Path:
    commits = spark.createDataFrame(commits_rows, schema=COMMITS_SCHEMA)
    changes = spark.createDataFrame(file_changes_rows, schema=FILE_CHANGES_SCHEMA)
    repo_dir = root / f"repo={REPO_ID}"

    for df, dataset in ((commits, "commits"), (changes, "file_changes")):
        partitions = {
            _week_partition(row["author_date"])
            for row in df.select("author_date").distinct().collect()
        }
        for year, week_start in sorted(partitions):
            subset = df.filter(
                (F.date_format(F.date_trunc("week", F.col("author_date")), "yyyy-MM-dd") == week_start)
            )
            target = (
                repo_dir
                / f"year={year}"
                / f"week_start={week_start}"
                / dataset
            )
            subset.write.mode("overwrite").parquet(target.as_posix())
    return repo_dir


def test_loc_matches_processing_implementation(spark: SparkSession) -> None:
    from processing.loc import (
        build_forest_dataframe as processing_build_forest,
        compute_loc_from_file_changes as processing_compute_loc,
        number_forest as processing_number_forest,
    )

    commits = spark.createDataFrame(_sample_commits(), schema=COMMITS_SCHEMA)
    changes = spark.createDataFrame(_sample_file_changes(), schema=FILE_CHANGES_SCHEMA)
    parent_pairs = []
    for row in commits.collect():
        parents = row["parent_hashes"]
        parent_pairs.append((row["commit_hash"], parents[0] if parents else None))

    our_rows, our_summary = number_forest(REPO_ID, parent_pairs)
    ref_rows, ref_summary = processing_number_forest(REPO_ID, parent_pairs)
    assert our_rows == ref_rows
    assert our_summary == ref_summary

    our_forest = build_forest_dataframe(spark, our_rows, 2)
    ref_forest = processing_build_forest(spark, ref_rows, 2)
    our_loc = {
        (row["commit_hash"], row["file_path"]): (row["loc_after"], row["loc_confident"])
        for row in compute_loc_from_file_changes(changes, our_forest).collect()
    }
    ref_loc = {
        (row["commit_hash"], row["file_path"]): (row["loc_after"], row["loc_confident"])
        for row in processing_compute_loc(changes, ref_forest).collect()
    }
    assert our_loc == ref_loc
    assert our_loc[("c1", "src/a.c")] == (10, True)
    assert our_loc[("c2", "src/a.c")] == (13, True)


def test_cleaning_matches_processing_implementation(spark: SparkSession) -> None:
    from processing.cleaning import clean_dataset as processing_clean_dataset

    rules = load_cleaning_rules()
    commits = spark.createDataFrame(_sample_commits(), schema=COMMITS_SCHEMA)
    changes = spark.createDataFrame(_sample_file_changes(), schema=FILE_CHANGES_SCHEMA)

    our_commits, our_changes = clean_dataset(
        commits, changes, rules, reference_time=REFERENCE
    )
    ref_commits, ref_changes = processing_clean_dataset(
        commits, changes, rules, reference_time=REFERENCE
    )

    def key_rows(df, columns):
        return sorted(tuple(row[column] for column in columns) for row in df.collect())

    change_key = ("commit_hash", "file_path", "author_name", "author_email", "added_lines", "deleted_lines")
    commit_key = ("commit_hash", "author_name", "author_email", "subject")
    assert key_rows(our_changes, change_key) == key_rows(ref_changes, change_key)
    assert key_rows(our_commits, commit_key) == key_rows(ref_commits, commit_key)

    rows = {row["file_path"] for row in our_changes.collect()}
    assert rows == {"src/a.c", "b.txt"}


def test_filter_counts_report_each_group(spark: SparkSession) -> None:
    rules = load_cleaning_rules()
    commits = spark.createDataFrame(_sample_commits(), schema=COMMITS_SCHEMA)
    changes = spark.createDataFrame(_sample_file_changes(), schema=FILE_CHANGES_SCHEMA)

    counts = filter_counts(commits, changes, rules, reference_time=REFERENCE)

    assert counts["merge"] == 1
    assert counts["binary"] == 1
    assert counts["zero_lines"] == 1
    assert counts["ignored_path"] == 2  # package-lock.json + assets/logo.png
    assert counts["bot"] == 1
    assert counts["date"] == 1
    assert counts["empty_path"] == 0
    assert counts["duplicate_rows"] == 1


def test_pipeline_writes_normalized_dataset_and_metadata(
    spark: SparkSession, tmp_path: Path
) -> None:
    input_root = tmp_path / "parquet"
    output_root = tmp_path / "cleaned"
    repo_dir = _write_parser_dataset(
        spark,
        input_root,
        _sample_commits(),
        _sample_file_changes(),
    )
    rules = load_cleaning_rules()

    meta = normalize_repository(
        spark,
        repo_dir,
        output_root,
        rules,
        reference_time=REFERENCE,
        shuffle_partitions=2,
    )

    assert meta["status"] == "success"
    assert meta["rows_file_changes"] == 3
    assert meta["rows_commits"] == 2
    assert meta["unresolved_gaps"] == []
    assert "GAP-19" in meta["gap_decisions"]
    assert "GAP-25" in meta["gap_decisions"]
    assert meta["filtered"]["merge"] == 1

    changes = load_normalized_file_changes(spark, output_root, REPO_ID)
    commits = load_normalized_commits(spark, output_root, REPO_ID)

    change_rows = {
        (row["commit_hash"], row["file_path"]): row for row in changes.collect()
    }
    assert set(change_rows) == {("c1", "src/a.c"), ("c2", "src/a.c"), ("c2", "b.txt")}
    assert change_rows[("c1", "src/a.c")]["loc_after"] == 10
    assert change_rows[("c2", "src/a.c")]["loc_after"] == 13
    assert change_rows[("c2", "b.txt")]["loc_after"] == 3
    assert change_rows[("c1", "src/a.c")]["repo_id"] == REPO_ID
    assert change_rows[("c1", "src/a.c")]["author_email"] == "alice@example.com"
    assert change_rows[("c1", "src/a.c")]["week_start"] == "2024-05-06"

    commit_hashes = {row["commit_hash"] for row in commits.collect()}
    assert commit_hashes == {"c1", "c2"}

    partition_dir = output_root / "file_changes" / f"repo={REPO_ID}" / "year=2024" / "week_start=2024-05-06"
    assert partition_dir.is_dir()

    meta_path = output_root / "_meta" / f"repo={REPO_ID}.json"
    payload = json.loads(meta_path.read_text(encoding="utf-8"))
    assert payload["repo"] == REPO_ID
    assert payload["loc_negative"] == 0
    assert (output_root / "_meta" / "run.json").is_file()


def test_pipeline_refuses_overwrite_without_force(
    spark: SparkSession, tmp_path: Path
) -> None:
    input_root = tmp_path / "parquet"
    output_root = tmp_path / "cleaned"
    repo_dir = _write_parser_dataset(
        spark,
        input_root,
        _sample_commits(),
        _sample_file_changes(),
    )
    rules = load_cleaning_rules()
    normalize_repository(
        spark, repo_dir, output_root, rules, reference_time=REFERENCE, shuffle_partitions=2
    )

    with pytest.raises(FileExistsError):
        normalize_repository(
            spark,
            repo_dir,
            output_root,
            rules,
            reference_time=REFERENCE,
            shuffle_partitions=2,
        )

    meta = normalize_repository(
        spark,
        repo_dir,
        output_root,
        rules,
        reference_time=REFERENCE,
        force=True,
        shuffle_partitions=2,
    )
    assert meta["status"] == "success"
    assert any((output_root / "_quarantine").rglob("part-*.parquet"))


def test_cli_rejects_missing_rules(tmp_path: Path) -> None:
    input_root = tmp_path / "parquet"
    (input_root / f"repo={REPO_ID}").mkdir(parents=True)
    result = cli.main(
        [
            "--input-root",
            str(input_root),
            "--output-root",
            str(tmp_path / "out"),
            "--rules",
            str(tmp_path / "missing.yaml"),
        ]
    )
    assert result == 2


def test_cli_rejects_unknown_repo_filter(tmp_path: Path) -> None:
    input_root = tmp_path / "parquet"
    (input_root / f"repo={REPO_ID}").mkdir(parents=True)
    result = cli.main(
        [
            "--input-root",
            str(input_root),
            "--output-root",
            str(tmp_path / "out"),
            "--repo",
            "does_not_exist",
        ]
    )
    assert result == 2


def test_incremental_delta_merges_before_loc(spark: SparkSession, tmp_path: Path) -> None:
    from ingestion.normalization.deltas import IncrementalNormalizationError  # noqa: F401

    now = REFERENCE
    bootstrap_commits = [
        (REPO_ID, "c1", [], _utc(2024, 5, 6), "Alice", "alice@example.com", "init", ""),
    ]
    bootstrap_changes = [
        (REPO_ID, "c1", "src/a.c", _utc(2024, 5, 6), "Alice", "alice@example.com", 10, 0, None, None, None, 1, now),
    ]
    input_root = tmp_path / "parquet"
    repo_dir = _write_parser_dataset(spark, input_root, bootstrap_commits, bootstrap_changes)

    raw_root = tmp_path / "raw"
    delta_raw = raw_root / REPO_ID / "deltas" / "c1-c3.raw"
    delta_raw.parent.mkdir(parents=True, exist_ok=True)
    delta_raw.write_bytes(b"--COMMIT--\x00delta")

    state_payload = {
        "state_version": 1,
        "repo_id": REPO_ID,
        "runs": [
            {"run_id": "boot-001", "mode": "bootstrap", "raw_path": str(raw_root / REPO_ID / "history.raw")},
            {"run_id": "inc-001", "mode": "incremental", "raw_path": str(delta_raw)},
        ],
    }
    (raw_root / REPO_ID / "extractor.state.json").write_text(
        json.dumps(state_payload),
        encoding="utf-8",
    )

    delta_commits = [
        (REPO_ID, "c2", ["c1"], _utc(2024, 5, 7), "Bob", "bob@example.com", "feat", ""),
        (REPO_ID, "c3", ["c2"], _utc(2024, 5, 8), "Bob", "bob@example.com", "trim", ""),
    ]
    delta_changes = [
        (REPO_ID, "c2", "src/a.c", _utc(2024, 5, 7), "Bob", "bob@example.com", 5, 2, None, None, None, 1, now),
        (REPO_ID, "c3", "src/a.c", _utc(2024, 5, 8), "Bob", "bob@example.com", 0, 3, None, None, None, 1, now),
    ]

    calls: list[Path] = []

    def fake_runner(raw_file: Path, repo_id: str, out_root: Path, ckpt_root: Path) -> None:
        calls.append(raw_file)
        _write_parser_dataset(spark, out_root, delta_commits, delta_changes)

    rules = load_cleaning_rules(PROJECT_ROOT / "config" / "cleaning_rules.yaml")
    delta_parquet_root = tmp_path / "parquet_deltas"
    delta_ckpt_root = tmp_path / "checkpoints_deltas"
    output_root = tmp_path / "cleaned"

    meta = normalize_repository(
        spark,
        repo_dir,
        output_root,
        rules,
        reference_time=REFERENCE,
        shuffle_partitions=2,
        raw_root=raw_root,
        delta_parquet_root=delta_parquet_root,
        delta_checkpoint_root=delta_ckpt_root,
        parser_runner=fake_runner,
    )
    assert meta["status"] == "success"
    assert meta["incremental_runs_merged"] == 1
    assert meta["unresolved_gaps"] == []
    assert len(calls) == 1

    fc_rows = {
        r["commit_hash"]: (r["loc_after"], r["loc_confident"])
        for r in load_normalized_file_changes(spark, output_root, REPO_ID).collect()
    }
    assert fc_rows == {
        "c1": (10, True),
        "c2": (13, True),
        "c3": (10, True),
    }

    # Lần chạy 2 dùng cache parsed.json, không gọi lại parser_runner
    output_root_2 = tmp_path / "cleaned_2"
    normalize_repository(
        spark,
        repo_dir,
        output_root_2,
        rules,
        reference_time=REFERENCE,
        shuffle_partitions=2,
        raw_root=raw_root,
        delta_parquet_root=delta_parquet_root,
        delta_checkpoint_root=delta_ckpt_root,
        parser_runner=fake_runner,
    )
    assert len(calls) == 1


def test_incremental_delta_without_bootstrap_raises(spark: SparkSession, tmp_path: Path) -> None:
    from ingestion.normalization.deltas import IncrementalNormalizationError

    repo_dir = tmp_path / "parquet" / f"repo={REPO_ID}"
    repo_dir.mkdir(parents=True)

    raw_root = tmp_path / "raw"
    delta_raw = raw_root / REPO_ID / "deltas" / "c1-c2.raw"
    delta_raw.parent.mkdir(parents=True, exist_ok=True)
    delta_raw.write_bytes(b"--COMMIT--")
    (raw_root / REPO_ID / "extractor.state.json").write_text(
        json.dumps(
            {
                "state_version": 1,
                "repo_id": REPO_ID,
                "runs": [{"run_id": "inc-001", "mode": "incremental", "raw_path": str(delta_raw)}],
            }
        ),
        encoding="utf-8",
    )

    rules = load_cleaning_rules(PROJECT_ROOT / "config" / "cleaning_rules.yaml")
    with pytest.raises(IncrementalNormalizationError, match="thiếu dữ liệu bootstrap"):
        normalize_repository(
            spark,
            repo_dir,
            tmp_path / "cleaned",
            rules,
            reference_time=REFERENCE,
            shuffle_partitions=2,
            raw_root=raw_root,
            delta_parquet_root=tmp_path / "parquet_deltas",
            delta_checkpoint_root=tmp_path / "checkpoints_deltas",
        )

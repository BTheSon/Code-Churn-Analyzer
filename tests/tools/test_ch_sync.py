"""Unit test cho tools/ch_sync (SYNC-01) với Parquet fixture + fake ClickHouse."""

from __future__ import annotations

import json
import re
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from tools.ch_sync.cli import main
from tools.ch_sync.errors import SyncConfigError, SyncConflictError, SyncDataError
from tools.ch_sync.filters import Filters
from tools.ch_sync.manifest import load_manifest
from tools.ch_sync.parquet import build_table_plan, dataset_checksum
from tools.ch_sync.registry import load_registry
from tools.ch_sync.runner import run_sync

SOURCE_VERSION = "2026-12-02T23:30:00Z"


# ---------------------------------------------------------------------------
# Fixture Parquet
# ---------------------------------------------------------------------------
def _write_parquet(path: Path, table: pa.Table) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)


def write_cleaned(root: Path, repo: str = "r1", week: str = "2026-01-05", rows: int = 2) -> None:
    base = root / "data" / "cleaned" / "file_changes" / f"repo={repo}" / "year=2026" / f"week_start={week}"
    table = pa.table(
        {
            "commit_hash": pa.array([f"c{index}" for index in range(rows)], pa.string()),
            "file_path": pa.array([f"src/f{index}.py" for index in range(rows)], pa.string()),
            "author_date": pa.array(
                [datetime(2026, 1, 5 + index, 10, 0) for index in range(rows)],
                pa.timestamp("ns"),
            ),
            "author_name": pa.array(["Alice"] * rows, pa.string()),
            "author_email": pa.array(["alice@example.com"] * rows, pa.string()),
            "added_lines": pa.array([Decimal("10")] * rows, pa.decimal128(20, 0)),
            "deleted_lines": pa.array([Decimal("2")] * rows, pa.decimal128(20, 0)),
            "is_bugfix": pa.array([None] * rows, pa.bool_()),
            "churn_type": pa.array([None] * rows, pa.string()),
            "schema_version": pa.array([1] * rows, pa.int32()),
            "updated_at": pa.array([datetime(2026, 1, 6, 9, 0)] * rows, pa.timestamp("ns")),
            "loc_after": pa.array([100] * rows, pa.int64()),
        }
    )
    _write_parquet(base / "part-0.parquet", table)


def write_file_week(root: Path, repo: str = "r1", week: str = "2026-01-05") -> None:
    base = root / "data" / "metrics" / "file_week" / f"repo={repo}" / f"week_start={week}"
    table = pa.table(
        {
            "file_path": pa.array(["src/a.py", "src/b.py"], pa.string()),
            "churn_abs": pa.array([10, 5], pa.int64()),
            "churn_rel": pa.array([0.1, None], pa.float64()),
            "churn_count": pa.array([2, 1], pa.int64()),
            "n_authors": pa.array([1, 1], pa.int64()),
            "entropy_contrib": pa.array([0.5, None], pa.float64()),
            "updated_at": pa.array([datetime(2026, 1, 7, 9, 0)] * 2, pa.timestamp("ns")),
            "loc_after_week_end": pa.array([100, 50], pa.int64()),
            "loc_valid": pa.array([True, True], pa.bool_()),
            "last_commit_hash": pa.array(["c1", "c2"], pa.string()),
        }
    )
    _write_parquet(base / "part-0.parquet", table)


def write_entropy(root: Path, repo: str = "r1") -> None:
    base = root / "data" / "metrics" / "repo_week_entropy" / f"repo={repo}"
    table = pa.table(
        {
            "week_start": pa.array([date(2026, 1, 5), date(2026, 1, 12)], pa.date32()),
            "n_files": pa.array([2, 1], pa.int64()),
            "total_churn": pa.array([15, 3], pa.int64()),
            "entropy_raw": pa.array([0.9, 0.0], pa.float64()),
            "entropy_norm": pa.array([0.9, 0.0], pa.float64()),
            "updated_at": pa.array([datetime(2026, 1, 7, 9, 0)] * 2, pa.timestamp("ns")),
        }
    )
    _write_parquet(base / "part-0.parquet", table)


# ---------------------------------------------------------------------------
# Fake ClickHouse + sink ghi lại batch id
# ---------------------------------------------------------------------------
class FakeClient:
    def __init__(self) -> None:
        self.commands: list[str] = []
        self.queries: list[str] = []
        self.inserts: list[tuple[str, list[dict]]] = []
        self.committed: set[str] = set()
        self.latest: str | None = None
        self.busy: dict | None = None
        self.anti_join_count = 0

    def command(self, sql: str) -> dict[str, str]:
        self.commands.append(sql)
        return {}

    def query(self, sql: str) -> list[dict]:
        self.queries.append(sql)
        if "_sync_ledger" in sql and "batch_id =" in sql:
            match = re.search(r"batch_id = '([^']+)'", sql)
            batch_id = match.group(1) if match else ""
            if batch_id in self.committed:
                return [
                    {
                        "batch_id": batch_id,
                        "status": "committed",
                        "checksum": "",
                        "rows_written": "0",
                        "source_version": self.latest or "2026-01-01 00:00:00.000",
                    }
                ]
            return []
        if "scope_hash =" in sql and "status IN" in sql:
            return [self.busy] if self.busy else []
        if "max(source_version)" in sql:
            return [{"version": self.latest}] if self.latest else []
        if "LEFT ANTI JOIN" in sql and "count()" in sql:
            return [{"c": str(self.anti_join_count)}]
        return []

    def insert_rows(self, table: str, columns, rows) -> int:
        self.inserts.append((table, [dict(row) for row in rows]))
        return len(rows)


def run(tmp_path: Path, client: FakeClient, **kwargs):
    return run_sync(
        root=tmp_path,
        registry=load_registry(),
        client_factory=lambda: client,
        **kwargs,
    )


def committed_batch_ids(client: FakeClient) -> set[str]:
    ids: set[str] = set()
    for sql in client.commands:
        if "INSERT INTO _sync_ledger" not in sql or "'committed'" not in sql:
            continue
        match = re.search(r"VALUES \('([^']+)'", sql)
        if match:
            ids.add(match.group(1))
    return ids


# ---------------------------------------------------------------------------
# Registry / plan
# ---------------------------------------------------------------------------
def test_registry_matches_sink_schema_and_modes():
    registry = load_registry()
    assert set(registry.tables) >= {"file_changes", "file_week_metrics", "repo_week_entropy"}
    assert registry.resolve_dataset("metrics")[0].logical_table == "file_week_metrics"


def test_plan_reads_hive_partitions_and_filters_week(tmp_path: Path):
    write_file_week(tmp_path, week="2026-01-05")
    write_file_week(tmp_path, week="2026-01-12")
    mapping = load_registry().tables["file_week_metrics"]
    plan = build_table_plan(
        mapping,
        tmp_path / "data" / "metrics" / "file_week",
        "replace_scope",
        Filters(repos=("r1",), week_from=date(2026, 1, 5), week_to=date(2026, 1, 5)),
    )
    assert plan.total_rows == 2
    assert plan.months_sorted == ("202601",)
    assert plan.months["202601"].weeks == (("r1", date(2026, 1, 5)),)


def test_entropy_reads_week_start_column(tmp_path: Path):
    write_entropy(tmp_path)
    plan = build_table_plan(
        load_registry().tables["repo_week_entropy"],
        tmp_path / "data" / "metrics" / "repo_week_entropy",
        "replace_scope",
        Filters(repos=("r1",)),
    )
    assert plan.total_rows == 2
    assert plan.months_sorted == ("202601",)
    assert plan.months["202601"].weeks == (
        ("r1", date(2026, 1, 5)),
        ("r1", date(2026, 1, 12)),
    )


def test_dataset_checksum_is_stable(tmp_path: Path):
    write_file_week(tmp_path)
    path = tmp_path / "data" / "metrics" / "file_week"
    assert dataset_checksum(path) == dataset_checksum(path)


# ---------------------------------------------------------------------------
# Sync hành vi
# ---------------------------------------------------------------------------
def test_metrics_uses_replace_scope_weeks_and_null_delete_ratio(tmp_path: Path):
    write_file_week(tmp_path)
    client = FakeClient()
    report = run(tmp_path, client, dataset="file_week_metrics", source_version=SOURCE_VERSION)

    assert [plan.mapping.logical_table for plan in report.plans] == ["file_week_metrics"]

    metrics_sql = "\n".join(client.commands)
    assert "ALTER TABLE file_week_metrics REPLACE PARTITION 202601" in metrics_sql
    assert "(repo, toString(week_start)) NOT IN (('r1', '2026-01-05'))" in metrics_sql

    table, rows = client.inserts[0]
    assert table == "file_week_metrics_staging"
    assert rows[0]["repo"] == "r1"
    assert rows[0]["week_start"] == "2026-01-05"
    assert rows[0]["delete_ratio"] is None


def test_file_changes_defaults_to_append_new_and_maps_author_date(tmp_path: Path):
    write_cleaned(tmp_path)
    client = FakeClient()
    run(tmp_path, client, dataset="cleaned", source_version=SOURCE_VERSION)

    sql = "\n".join(client.commands)
    assert "LEFT ANTI JOIN" in sql

    table, rows = client.inserts[0]
    assert table == "file_changes_staging"
    assert rows[0]["committed_at"] == "2026-01-05 10:00:00"
    assert rows[0]["schema_version"] == 1
    assert rows[0]["churn_type"] == ""
    assert rows[0]["is_bugfix"] is None
    assert rows[0]["added_lines"] == 10


def test_second_run_skips_committed_batch(tmp_path: Path):
    write_file_week(tmp_path)
    client = FakeClient()

    # Chạy lần 1 (chỉ bảng file_week_metrics để cô lập batch id).
    run_sync(
        root=tmp_path,
        registry=load_registry(),
        client_factory=lambda: client,
        dataset="file_week_metrics",
        source_version=SOURCE_VERSION,
    )
    client.committed |= committed_batch_ids(client)
    assert client.committed

    client.inserts.clear()
    client.commands.clear()
    report = run_sync(
        root=tmp_path,
        registry=load_registry(),
        client_factory=lambda: client,
        dataset="file_week_metrics",
        source_version=SOURCE_VERSION,
    )

    assert [outcome.skipped for outcome in report.outcomes] == [True]
    assert client.inserts == []


def test_stale_source_maps_to_conflict(tmp_path: Path):
    write_file_week(tmp_path)
    client = FakeClient()
    client.latest = "2026-12-31 00:00:00.000"

    with pytest.raises(SyncConflictError) as excinfo:
        run(tmp_path, client, dataset="file_week_metrics", source_version="2026-01-01T00:00:00Z")
    assert excinfo.value.exit_code == 3

    # --force cho phép ghi đè.
    run(
        tmp_path,
        client,
        dataset="file_week_metrics",
        source_version="2026-01-01T00:00:00Z",
        force=True,
    )


def test_missing_required_source_column_fails(tmp_path: Path):
    base = tmp_path / "data" / "metrics" / "file_week" / "repo=r1" / "week_start=2026-01-05"
    table = pa.table(
        {
            "file_path": pa.array(["a.py"], pa.string()),
            "churn_abs": pa.array([1], pa.int64()),
            "churn_count": pa.array([1], pa.int64()),
            "n_authors": pa.array([1], pa.int64()),
        }
    )
    _write_parquet(base / "part-0.parquet", table)

    with pytest.raises(SyncDataError, match="updated_at"):
        run(tmp_path, FakeClient(), dataset="file_week_metrics", source_version=SOURCE_VERSION)


def test_empty_dataset_fails_with_exit1(tmp_path: Path):
    (tmp_path / "data" / "metrics" / "file_week").mkdir(parents=True)
    with pytest.raises(SyncDataError):
        run(tmp_path, FakeClient(), dataset="file_week_metrics", source_version=SOURCE_VERSION)


# ---------------------------------------------------------------------------
# Manifest
# ---------------------------------------------------------------------------
def _write_manifest(tmp_path: Path, overrides: dict | None = None) -> Path:
    manifest = {
        "source": "parquet_sync",
        "source_version": SOURCE_VERSION,
        "schema_version": 1,
        "mode": "replace_scope",
        "scope": {"repos": ["r1"], "week_start_from": "2026-01-05", "week_start_to": "2026-01-05"},
        "tables": [
            {
                "logical_table": "file_week_metrics",
                "format": "parquet",
                "path": "data/metrics/file_week",
            }
        ],
    }
    manifest.update(overrides or {})
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    return path


def test_manifest_requires_source_version(tmp_path: Path):
    write_file_week(tmp_path)
    manifest = _write_manifest(tmp_path, {"source_version": ""})
    with pytest.raises(SyncConfigError, match="source_version"):
        load_manifest(manifest, tmp_path, load_registry())


def test_manifest_rows_mismatch_fails_before_write(tmp_path: Path):
    write_file_week(tmp_path)
    manifest = _write_manifest(
        tmp_path,
        {
            "tables": [
                {
                    "logical_table": "file_week_metrics",
                    "format": "parquet",
                    "path": "data/metrics/file_week",
                    "rows": 99,
                }
            ]
        },
    )
    client = FakeClient()
    with pytest.raises(SyncDataError, match="dòng"):
        run_sync(
            root=tmp_path,
            registry=load_registry(),
            client_factory=lambda: client,
            manifest=load_manifest(manifest, tmp_path, load_registry()),
        )
    assert client.commands == []


def test_manifest_checksum_mismatch_fails(tmp_path: Path):
    write_file_week(tmp_path)
    manifest = _write_manifest(
        tmp_path,
        {
            "tables": [
                {
                    "logical_table": "file_week_metrics",
                    "format": "parquet",
                    "path": "data/metrics/file_week",
                    "checksum": "sha256:deadbeef",
                }
            ]
        },
    )
    with pytest.raises(SyncDataError, match="checksum"):
        run_sync(
            root=tmp_path,
            registry=load_registry(),
            client_factory=lambda: FakeClient(),
            manifest=load_manifest(manifest, tmp_path, load_registry()),
        )


def test_manifest_dry_run_does_not_connect(tmp_path: Path):
    write_file_week(tmp_path)
    manifest = _write_manifest(tmp_path)

    def forbidden_factory():  # pragma: no cover - phải không được gọi
        raise AssertionError("dry-run không được kết nối ClickHouse")

    report = run_sync(
        root=tmp_path,
        registry=load_registry(),
        client_factory=forbidden_factory,
        manifest=load_manifest(manifest, tmp_path, load_registry()),
        dry_run=True,
    )
    assert report.dry_run is True
    assert report.plans[0].total_rows == 2


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def test_cli_requires_source_version_without_manifest(tmp_path: Path):
    assert main(["--dataset", "metrics", "--root", str(tmp_path)]) == 2


def test_cli_requires_manifest_or_dataset(tmp_path: Path):
    assert main(["--root", str(tmp_path)]) == 2


def test_cli_dry_run_exit_zero(tmp_path: Path):
    write_file_week(tmp_path)
    code = main(
        [
            "--dataset",
            "file_week_metrics",
            "--root",
            str(tmp_path),
            "--source-version",
            SOURCE_VERSION,
            "--dry-run",
        ]
    )
    assert code == 0


def test_cli_rejects_file_changes_replace_scope_without_manifest(tmp_path: Path):
    write_cleaned(tmp_path)
    code = main(
        [
            "--dataset",
            "cleaned",
            "--root",
            str(tmp_path),
            "--source-version",
            SOURCE_VERSION,
            "--mode",
            "replace_scope",
            "--dry-run",
        ]
    )
    assert code == 2

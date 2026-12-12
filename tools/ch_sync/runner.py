"""Điều phối sync Parquet → ClickHouse qua sink CH-01."""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, Callable

from storage.clickhouse.sink import (
    ClickHouseError,
    ClickHouseSink,
    HttpClickHouseClient,
    LedgerConflictError,
    SinkError,
    StaleSourceError,
    ValidationError,
    WriterBusyError,
)

from .errors import SyncConfigError, SyncConflictError, SyncDataError
from .filters import Filters
from .manifest import Manifest
from .parquet import TablePlan, build_table_plan, read_month_rows
from .registry import Registry, TableMapping, load_registry

LOGGER = logging.getLogger("tools.ch_sync")
SOURCE = "parquet_sync"


@dataclass(frozen=True)
class TableTarget:
    mapping: TableMapping
    mode: str
    path: Path
    expected_rows: int | None = None
    expected_checksum: str = ""
    batch_base: str | None = None


@dataclass(frozen=True)
class BatchOutcome:
    logical_table: str
    month: str
    batch_id: str
    rows: int
    skipped: bool


@dataclass(frozen=True)
class SyncReport:
    dry_run: bool
    source_version: str
    plans: tuple[TablePlan, ...]
    outcomes: tuple[BatchOutcome, ...] = ()


def run_sync(
    *,
    filters: Filters | None = None,
    dataset: str | None = None,
    manifest: Manifest | None = None,
    source_version: str | None = None,
    mode: str | None = None,
    dry_run: bool = False,
    force: bool = False,
    root: Path = Path("."),
    registry: Registry | None = None,
    client_factory: Callable[[], Any] | None = None,
) -> SyncReport:
    """Lập kế hoạch và (nếu không dry-run) ghi qua ClickHouse sink."""

    if dataset and manifest:
        raise SyncConfigError("Chỉ dùng một trong --dataset hoặc --manifest")

    registry = registry or load_registry()
    filters = filters or Filters()
    if manifest is not None:
        filters = filters.merge(manifest.filters)
        version = manifest.source_version
        targets = _manifest_targets(registry, manifest, mode)
    elif dataset:
        if not source_version:
            raise SyncConfigError(
                "Thiếu --source-version: Parquet hiện có không kèm manifest (GAP-21)"
            )
        version = source_version
        targets = _dataset_targets(registry, dataset, mode, root)
    else:
        raise SyncConfigError("Cần --manifest hoặc --dataset")

    if not targets:
        raise SyncConfigError("Không có bảng nào để sync")

    plans: list[TablePlan] = []
    for target in targets:
        plan = build_table_plan(target.mapping, target.path, target.mode, filters)
        if target.expected_checksum and target.expected_checksum != plan.checksum:
            raise SyncDataError(
                f"{target.mapping.logical_table}: checksum manifest "
                f"{target.expected_checksum} khác checksum thực tế {plan.checksum}"
            )
        if target.expected_rows is not None and target.expected_rows != plan.total_rows:
            raise SyncDataError(
                f"{target.mapping.logical_table}: manifest ghi {target.expected_rows} dòng, "
                f"thực tế {plan.total_rows} dòng sau khi lọc"
            )
        if plan.total_rows == 0:
            raise SyncDataError(
                f"{target.mapping.logical_table}: không có dữ liệu sau khi lọc ({filters.describe()})"
            )
        plans.append(plan)

    report = SyncReport(dry_run=dry_run, source_version=version, plans=tuple(plans))
    if dry_run:
        return report

    client = (client_factory or HttpClickHouseClient.from_env)()
    sink = ClickHouseSink(client)
    sink.ensure_schema()

    outcomes: list[BatchOutcome] = []
    for plan in plans:
        for month in plan.months_sorted:
            rows = read_month_rows(plan, month)
            if not rows:
                continue
            scope = _build_scope(plan, month, rows)
            batch_id = _batch_id(
                plan=plan,
                month=month,
                rows=len(rows),
                scope=scope,
                source_version=version,
                base=_batch_base(targets, plan),
            )
            outcome = _load_month(
                sink=sink,
                plan=plan,
                month=month,
                rows=rows,
                scope=scope,
                batch_id=batch_id,
                source_version=version,
                force=force,
            )
            outcomes.append(outcome)
            LOGGER.info(
                "%s %s rows=%d batch=%s%s",
                plan.mapping.logical_table,
                month,
                len(rows),
                batch_id,
                " (skipped)" if outcome.skipped else "",
            )

    return SyncReport(
        dry_run=False,
        source_version=version,
        plans=tuple(plans),
        outcomes=tuple(outcomes),
    )


def run_rebuild_daily(
    months: list[str],
    *,
    client_factory: Callable[[], Any] | None = None,
) -> None:
    """Rebuild `daily_activity` theo tháng (mode replace)."""

    if not months:
        raise SyncConfigError("Thiếu tháng cần rebuild")
    client = (client_factory or HttpClickHouseClient.from_env)()
    sink = ClickHouseSink(client)
    sink.ensure_schema()
    # handle không được dùng trong rebuild_daily_activity (xem sink CH-01).
    sink.rebuild_daily_activity(None, months)
    LOGGER.info("Đã rebuild daily_activity cho: %s", ", ".join(months))


# ---------------------------------------------------------------------------
# Target resolution
# ---------------------------------------------------------------------------
def _manifest_targets(
    registry: Registry, manifest: Manifest, mode_override: str | None
) -> list[TableTarget]:
    targets: list[TableTarget] = []
    for entry in manifest.tables:
        mapping = registry.tables[entry.logical_table]
        resolved = mode_override or entry.mode or manifest.mode or mapping.default_mode
        _validate_mode(mapping, resolved, via_manifest=True)
        targets.append(
            TableTarget(
                mapping=mapping,
                mode=resolved,
                path=entry.path,
                expected_rows=entry.rows,
                expected_checksum=entry.checksum,
                batch_base=manifest.batch_id,
            )
        )
    return targets


def _dataset_targets(
    registry: Registry, dataset: str, mode_override: str | None, root: Path
) -> list[TableTarget]:
    targets: list[TableTarget] = []
    for mapping in registry.resolve_dataset(dataset):
        resolved = mode_override or mapping.default_mode
        _validate_mode(mapping, resolved, via_manifest=False)
        path = Path(mapping.path)
        if not path.is_absolute():
            path = Path(root) / path
        targets.append(TableTarget(mapping=mapping, mode=resolved, path=path))
    return targets


def _validate_mode(mapping: TableMapping, mode: str, *, via_manifest: bool) -> None:
    if mode not in mapping.modes:
        raise SyncConfigError(
            f"{mapping.logical_table}: mode {mode!r} không được registry cho phép {mapping.modes}"
        )
    if mapping.logical_table == "file_changes" and mode == "replace_scope":
        if not via_manifest:
            raise SyncConfigError(
                "file_changes: replace_scope chỉ dùng qua manifest (snapshot toàn bộ tháng); "
                "với --dataset hãy dùng append_new/upsert_partition"
            )
        LOGGER.warning(
            "file_changes replace_scope: manifest phải chứa toàn bộ dữ liệu của tháng, "
            "nếu không dữ liệu ngoài batch trong tháng sẽ bị thay"
        )


# ---------------------------------------------------------------------------
# Batch
# ---------------------------------------------------------------------------
def _build_scope(plan: TablePlan, month: str, rows: list[dict[str, Any]]) -> dict[str, Any]:
    if plan.mapping.logical_table == "file_changes":
        return {"months": [month]}

    weeks = {
        (str(row["repo"]), _iso_date(row["week_start"]))
        for row in rows
        if row.get("week_start") is not None
    }
    if not weeks:
        raise SyncDataError(f"{plan.mapping.logical_table} {month}: không có week_start")
    return {
        "weeks": [
            {"repo": repo, "week_start": week} for repo, week in sorted(weeks)
        ]
    }


def _batch_id(
    *,
    plan: TablePlan,
    month: str,
    rows: int,
    scope: dict[str, Any],
    source_version: str,
    base: str | None,
) -> str:
    payload = {
        "base": base or "",
        "checksum": plan.checksum,
        "mode": plan.mode,
        "month": month,
        "path": plan.path.as_posix(),
        "rows": rows,
        "scope": scope,
        "source": SOURCE,
        "source_version": source_version,
        "table": plan.mapping.target,
    }
    blob = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return "sha256:" + hashlib.sha256(blob.encode("utf-8")).hexdigest()


def _batch_base(targets: list[TableTarget], plan: TablePlan) -> str | None:
    for target in targets:
        if target.mapping.logical_table == plan.mapping.logical_table:
            return target.batch_base
    return None


def _load_month(
    *,
    sink: ClickHouseSink,
    plan: TablePlan,
    month: str,
    rows: list[dict[str, Any]],
    scope: dict[str, Any],
    batch_id: str,
    source_version: str,
    force: bool,
) -> BatchOutcome:
    mapping = plan.mapping
    try:
        handle = sink.begin_batch(
            batch_id=batch_id,
            source=SOURCE,
            source_version=source_version,
            scope=scope,
            mode=plan.mode,
            target_table=mapping.target,
            checksum=plan.checksum,
            force=force,
        )
        if handle.skipped:
            return BatchOutcome(
                logical_table=mapping.logical_table,
                month=month,
                batch_id=batch_id,
                rows=0,
                skipped=True,
            )
        if mapping.logical_table == "file_changes":
            sink.load_file_changes(handle, rows)
        else:
            sink.replace_table_scope(handle, mapping.target, rows)
        sink.commit_batch(handle)
    except (StaleSourceError, WriterBusyError, LedgerConflictError) as exc:
        raise SyncConflictError(f"{mapping.logical_table} {month}: {exc}") from exc
    except ValidationError as exc:
        raise SyncDataError(f"{mapping.logical_table} {month}: {exc}") from exc
    except ClickHouseError as exc:
        raise SyncDataError(f"{mapping.logical_table} {month}: {exc}") from exc
    except SinkError as exc:
        raise SyncDataError(f"{mapping.logical_table} {month}: {exc}") from exc

    return BatchOutcome(
        logical_table=mapping.logical_table,
        month=month,
        batch_id=batch_id,
        rows=len(rows),
        skipped=False,
    )


def _iso_date(value: Any) -> str:
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return str(value)[:10]

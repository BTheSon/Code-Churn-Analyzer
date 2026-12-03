"""Benchmark skew và hiệu năng cho pipeline churn/entropy.

Mỗi variant chạy trong một SparkSession riêng, bật event log và Spark UI.
Sau khi session dừng, script đọc event log JSON để lấy thời gian task, input
records/bytes, shuffle, spill và GC. Nhờ vậy số liệu không phụ thuộc ảnh UI.

Variant:
- baseline: AQE off, 200 shuffle partitions, không repartition trước khi ghi.
- optimized: AQE on, 8 shuffle partitions, repartition theo (repo, week_start).
- optimized_write: như optimized nhưng ghi Parquet để đo file layout.
- salted: chỉ chạy khi cổng quyết định đạt và có --run-salted.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import statistics
import sys
import time
from collections import defaultdict
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import pyarrow.parquet as pq

from processing.build_metrics import (
    _write_entropy,
    _write_file_week,
)
from processing.entropy import attach_entropy_contrib, compute_entropy
from processing.metrics import (
    build_file_week,
    deduplicate_file_changes,
    list_cleaned_repos,
    read_file_changes,
)
from processing.spark import (
    PROJECT_ROOT,
    configure_console_encoding,
    create_spark_session,
)

DEFAULT_CLEANED_ROOT = PROJECT_ROOT / "data" / "cleaned" / "file_changes"
DEFAULT_BENCHMARK_ROOT = PROJECT_ROOT / "data" / "metrics" / "_benchmark"

VARIANTS: dict[str, dict[str, Any]] = {
    "baseline": {
        "aqe": "false",
        "shuffle_partitions": 200,
        "repartition_keys": False,
        "write": False,
        "salt_buckets": 0,
    },
    "optimized": {
        "aqe": "true",
        "shuffle_partitions": 8,
        "repartition_keys": True,
        "write": False,
        "salt_buckets": 0,
    },
    "baseline_write": {
        "aqe": "false",
        "shuffle_partitions": 200,
        "repartition_keys": False,
        "write": True,
        "salt_buckets": 0,
    },
    "optimized_write": {
        "aqe": "true",
        "shuffle_partitions": 8,
        "repartition_keys": True,
        "write": True,
        "salt_buckets": 0,
    },
    "salted": {
        "aqe": "true",
        "shuffle_partitions": 8,
        "repartition_keys": True,
        "write": False,
        "salt_buckets": 4,
    },
}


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


def _percentile(values: list[float], q: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    position = (len(ordered) - 1) * q
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = position - lower
    return float(
        ordered[lower] + (ordered[upper] - ordered[lower]) * fraction
    )


def _stats(values: Iterable[float | int | None]) -> dict[str, Any]:
    clean = [float(value) for value in values if value is not None]
    if not clean:
        return {
            "count": 0,
            "min": None,
            "median": None,
            "p95": None,
            "max": None,
            "max_median": None,
            "max_median_nonzero": None,
            "mean": None,
            "sum": 0.0,
        }
    median = statistics.median(clean)
    maximum = max(clean)
    nonzero = [value for value in clean if value > 0]
    nonzero_median = statistics.median(nonzero) if nonzero else 0.0
    return {
        "count": len(clean),
        "min": min(clean),
        "median": median,
        "p95": _percentile(clean, 0.95),
        "max": maximum,
        "max_median": (maximum / median) if median > 0 else None,
        "max_median_nonzero": (
            (max(nonzero) / nonzero_median)
            if nonzero and nonzero_median > 0
            else None
        ),
        "mean": sum(clean) / len(clean),
        "sum": sum(clean),
    }


def _find_event_log(event_dir: Path) -> Path | None:
    files = [path for path in event_dir.rglob("*") if path.is_file()]
    if not files:
        return None
    events = [path for path in files if path.name.startswith("events_")]
    candidates = events or files
    return max(candidates, key=lambda path: path.stat().st_mtime)


def parse_event_log(path: Path) -> dict[str, Any]:
    """Đọc event log JSON và tổng hợp metrics theo stage và toàn job."""
    stages: dict[int, dict[str, Any]] = {}
    tasks: list[dict[str, Any]] = []
    application_start: int | None = None
    application_end: int | None = None

    with path.open("r", encoding="utf-8", errors="replace") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            name = event.get("Event")
            if name == "SparkListenerApplicationStart":
                application_start = event.get("Timestamp")
            elif name == "SparkListenerApplicationEnd":
                application_end = event.get("Timestamp")
            elif name == "SparkListenerStageSubmitted":
                info = event.get("Stage Info") or {}
                stage_id = info.get("Stage ID")
                stages[stage_id] = {
                    "stage_id": stage_id,
                    "name": info.get("Stage Name"),
                    "num_tasks": info.get("Number of Tasks"),
                    "submission_time": info.get("Submission Time"),
                    "completion_time": None,
                }
            elif name == "SparkListenerStageCompleted":
                info = event.get("Stage Info") or {}
                stage_id = info.get("Stage ID")
                entry = stages.setdefault(
                    stage_id,
                    {
                        "stage_id": stage_id,
                        "name": info.get("Stage Name"),
                        "num_tasks": None,
                        "submission_time": None,
                        "completion_time": None,
                    },
                )
                entry["name"] = info.get("Stage Name") or entry.get("name")
                entry["num_tasks"] = (
                    info.get("Number of Tasks") or entry.get("num_tasks")
                )
                entry["completion_time"] = info.get("Completion Time")
            elif name == "SparkListenerTaskEnd":
                metrics = event.get("Task Metrics") or {}
                input_metrics = metrics.get("Input Metrics") or {}
                shuffle_read = metrics.get("Shuffle Read Metrics") or {}
                shuffle_write = metrics.get("Shuffle Write Metrics") or {}
                tasks.append(
                    {
                        "stage_id": event.get("Stage ID"),
                        "duration_ms": metrics.get("Executor Run Time", 0),
                        "input_records": input_metrics.get("Records Read", 0),
                        "input_bytes": input_metrics.get("Bytes Read", 0),
                        "shuffle_read_bytes": (
                            shuffle_read.get("Remote Bytes Read", 0)
                            + shuffle_read.get("Local Bytes Read", 0)
                        ),
                        "shuffle_read_records": shuffle_read.get(
                            "Total Records Read", 0
                        ),
                        "shuffle_write_bytes": shuffle_write.get(
                            "Shuffle Bytes Written", 0
                        ),
                        "shuffle_write_records": shuffle_write.get(
                            "Shuffle Records Written", 0
                        ),
                        "memory_spill_bytes": metrics.get(
                            "Memory Bytes Spilled", 0
                        ),
                        "disk_spill_bytes": metrics.get(
                            "Disk Bytes Spilled", 0
                        ),
                        "gc_ms": metrics.get("JVM GC Time", 0),
                    }
                )

    stage_rows: list[dict[str, Any]] = []
    for stage_id, info in sorted(
        stages.items(), key=lambda item: (item[0] is None, item[0])
    ):
        stage_tasks = [
            task for task in tasks if task["stage_id"] == stage_id
        ]
        duration = None
        if info.get("submission_time") and info.get("completion_time"):
            duration = (
                info["completion_time"] - info["submission_time"]
            )
        stage_rows.append(
            {
                "stage_id": stage_id,
                "name": info.get("name"),
                "num_tasks": info.get("num_tasks"),
                "duration_ms": duration,
                "task_duration_ms": _stats(
                    task["duration_ms"] for task in stage_tasks
                ),
                "input_records": _stats(
                    task["input_records"] for task in stage_tasks
                ),
                "input_bytes": _stats(
                    task["input_bytes"] for task in stage_tasks
                ),
                "shuffle_read_bytes": sum(
                    task["shuffle_read_bytes"] for task in stage_tasks
                ),
                "shuffle_read_records": sum(
                    task["shuffle_read_records"] for task in stage_tasks
                ),
                "shuffle_write_bytes": sum(
                    task["shuffle_write_bytes"] for task in stage_tasks
                ),
                "shuffle_write_records": sum(
                    task["shuffle_write_records"] for task in stage_tasks
                ),
                "memory_spill_bytes": sum(
                    task["memory_spill_bytes"] for task in stage_tasks
                ),
                "disk_spill_bytes": sum(
                    task["disk_spill_bytes"] for task in stage_tasks
                ),
                "gc_ms": sum(task["gc_ms"] for task in stage_tasks),
            }
        )

    overall = {
        "tasks": len(tasks),
        "task_duration_ms": _stats(
            task["duration_ms"] for task in tasks
        ),
        "input_records": _stats(task["input_records"] for task in tasks),
        "input_bytes": _stats(task["input_bytes"] for task in tasks),
        "shuffle_read_bytes": sum(
            task["shuffle_read_bytes"] for task in tasks
        ),
        "shuffle_read_records": sum(
            task["shuffle_read_records"] for task in tasks
        ),
        "shuffle_write_bytes": sum(
            task["shuffle_write_bytes"] for task in tasks
        ),
        "shuffle_write_records": sum(
            task["shuffle_write_records"] for task in tasks
        ),
        "memory_spill_bytes": sum(
            task["memory_spill_bytes"] for task in tasks
        ),
        "disk_spill_bytes": sum(
            task["disk_spill_bytes"] for task in tasks
        ),
        "gc_ms": sum(task["gc_ms"] for task in tasks),
        "stage_count": len(stage_rows),
    }
    wall_seconds = (
        round((application_end - application_start) / 1000, 3)
        if application_start is not None and application_end is not None
        else None
    )
    return {
        "stages": stage_rows,
        "overall": overall,
        "application_start_ms": application_start,
        "application_end_ms": application_end,
        "wall_seconds": wall_seconds,
    }


def _parquet_dir_stats(root: Path) -> dict[str, Any]:
    files = list(root.rglob("*.parquet"))
    total_bytes = sum(path.stat().st_size for path in files)
    rows = 0
    partitions: dict[tuple[str, str], int] = defaultdict(int)
    for path in files:
        metadata = pq.ParquetFile(path).metadata
        count = metadata.num_rows
        rows += count
        parts = path.parts
        repo = next(
            (part[5:] for part in parts if part.startswith("repo=")), None
        )
        week = next(
            (
                part[11:]
                for part in parts
                if part.startswith("week_start=")
            ),
            None,
        )
        if repo is not None and week is not None:
            partitions[(repo, week)] += count
    return {
        "files": len(files),
        "bytes": total_bytes,
        "rows": rows,
        "partitions": len(partitions),
        "rows_per_partition": _stats(partitions.values()),
        "file_size_bytes": _stats(
            path.stat().st_size for path in files
        ),
    }


def input_distribution(
    cleaned_root: Path,
    start_week: str | None = None,
    end_week: str | None = None,
) -> dict[str, Any]:
    """Đo phân phối records theo repo và (repo, week_start) từ metadata."""
    per_partition: dict[tuple[str, str], int] = defaultdict(int)
    per_repo: dict[str, int] = defaultdict(int)
    files = sorted(
        cleaned_root.glob("repo=*/year=*/week_start=*/*.parquet")
    )
    for path in files:
        parts = path.parts
        repo = next(
            (part[5:] for part in parts if part.startswith("repo=")), None
        )
        week = next(
            (
                part[11:]
                for part in parts
                if part.startswith("week_start=")
            ),
            None,
        )
        if repo is None or week is None:
            continue
        if start_week is not None and week < start_week:
            continue
        if end_week is not None and week > end_week:
            continue
        metadata = pq.ParquetFile(path).metadata
        per_partition[(repo, week)] += metadata.num_rows
        per_repo[repo] += metadata.num_rows
    overall = _stats(per_partition.values())
    by_repo = {
        repo: {
            "rows": rows,
            "partitions": len(
                [key for key in per_partition if key[0] == repo]
            ),
            "rows_per_partition": _stats(
                value
                for key, value in per_partition.items()
                if key[0] == repo
            ),
        }
        for repo, rows in sorted(per_repo.items())
    }
    weeks = sorted({key[1] for key in per_partition})
    return {
        "files": len(files),
        "rows": sum(per_partition.values()),
        "partitions": len(per_partition),
        "min_week": weeks[0] if weeks else None,
        "max_week": weeks[-1] if weeks else None,
        "rows_per_repo_week": overall,
        "by_repo": by_repo,
    }


def _environment() -> dict[str, Any]:
    import pyspark

    return {
        "platform": platform.platform(),
        "python": sys.version.split()[0],
        "pyspark": pyspark.__version__,
        "java": os.environ.get("JAVA_HOME", ""),
        "logical_cpus": os.cpu_count(),
        "total_memory_bytes": _total_memory(),
        "project_root": str(PROJECT_ROOT),
    }


def _total_memory() -> int | None:
    try:
        import ctypes

        class MemoryStatus(ctypes.Structure):
            _fields_ = [
                ("dwLength", ctypes.c_ulong),
                ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong),
                ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong),
                ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong),
                ("ullAvailVirtual", ctypes.c_ulonglong),
                ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
            ]

        status = MemoryStatus()
        status.dwLength = ctypes.sizeof(MemoryStatus)
        ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status))
        return int(status.ullTotalPhys)
    except Exception:
        return None


def run_once(
    variant: str,
    run_index: int,
    repos: list[str],
    cleaned_root: Path,
    benchmark_root: Path,
    driver_memory: str,
    master: str,
    start_week: str | None = None,
    end_week: str | None = None,
) -> dict[str, Any]:
    config = VARIANTS[variant]
    event_dir = (
        benchmark_root / "events" / f"{variant}_{run_index}"
    ).resolve()
    output_dir = (
        benchmark_root / "output" / f"{variant}_{run_index}"
    ).resolve()
    for path in (event_dir, output_dir):
        if path.exists():
            shutil.rmtree(path, ignore_errors=True)
    event_dir.mkdir(parents=True, exist_ok=True)

    print(
        f"--- benchmark {variant} run {run_index}: "
        f"AQE={config['aqe']} shuffle={config['shuffle_partitions']} ---",
        flush=True,
    )
    spark = create_spark_session(
        app_name=f"benchmark-{variant}-{run_index}",
        driver_memory=driver_memory,
        shuffle_partitions=config["shuffle_partitions"],
        master=master,
        extra_configs={
            "spark.sql.adaptive.enabled": config["aqe"],
            "spark.sql.adaptive.skewJoin.enabled": config["aqe"],
            "spark.ui.enabled": "true",
            "spark.eventLog.enabled": "true",
            "spark.eventLog.dir": event_dir.as_uri(),
            "spark.eventLog.compress": "false",
        },
    )
    started = time.monotonic()
    try:
        for repo_index, repo in enumerate(repos):
            raw = read_file_changes(
                spark,
                cleaned_root,
                repo=repo,
                start_week=(
                    date.fromisoformat(start_week)
                    if start_week
                    else None
                ),
                end_week=(
                    date.fromisoformat(end_week)
                    if end_week
                    else None
                ),
            )
            deduped = deduplicate_file_changes(raw)
            file_week = build_file_week(deduped)
            entropy = compute_entropy(
                file_week, salt_buckets=config["salt_buckets"]
            )
            file_week = attach_entropy_contrib(file_week, entropy)
            if config["write"]:
                mode = "overwrite" if repo_index == 0 else "append"
                _write_file_week(
                    file_week,
                    output_dir / "file_week",
                    shuffle_partitions=config["shuffle_partitions"],
                    mode=mode,
                    repartition_keys=config["repartition_keys"],
                )
                _write_entropy(
                    entropy,
                    output_dir / "repo_week_entropy",
                    mode=mode,
                )
            else:
                file_week.count()
    finally:
        wall_seconds = round(time.monotonic() - started, 3)
        spark.stop()

    event_log = _find_event_log(event_dir)
    if event_log is None:
        raise RuntimeError(
            f"Không tìm thấy event log trong {event_dir}"
        )
    metrics = parse_event_log(event_log)
    output = (
        {
            "file_week": _parquet_dir_stats(output_dir / "file_week"),
            "repo_week_entropy": _parquet_dir_stats(
                output_dir / "repo_week_entropy"
            ),
        }
        if config["write"]
        else None
    )
    print(
        f"--- benchmark {variant} run {run_index}: "
        f"{wall_seconds}s, {metrics['overall']['tasks']} task ---",
        flush=True,
    )
    return {
        "variant": variant,
        "run": run_index,
        "wall_seconds": wall_seconds,
        "config": {
            "aqe": config["aqe"],
            "shuffle_partitions": config["shuffle_partitions"],
            "repartition_keys": config["repartition_keys"],
            "salt_buckets": config["salt_buckets"],
            "write": config["write"],
        },
        "event_log": str(event_log),
        "stages": metrics["stages"],
        "overall": metrics["overall"],
        "output": output,
    }


def salting_gate(optimized: dict[str, Any]) -> dict[str, Any]:
    """Đánh giá cổng salting trên stage có task chậm nhất (không gồm task 0ms)."""
    stages = optimized.get("stages", [])
    critical = max(
        stages,
        key=lambda stage: stage.get("task_duration_ms", {}).get("max") or 0,
        default={},
    )
    duration = critical.get("task_duration_ms", {})
    records = critical.get("input_records", {})
    spill = (
        critical.get("memory_spill_bytes", 0)
        + critical.get("disk_spill_bytes", 0)
    )
    duration_ratio = duration.get("max_median_nonzero") or 0.0
    records_ratio = records.get("max_median_nonzero") or 0.0
    passes = duration_ratio > 3 and records_ratio > 10 and spill > 0
    return {
        "critical_stage_id": critical.get("stage_id"),
        "critical_stage_name": critical.get("name"),
        "task_duration_max_median": duration_ratio,
        "input_records_max_median": records_ratio,
        "spill_bytes": spill,
        "passes": passes,
        "criteria": "duration_max_median_nonzero > 3 AND "
        "records_max_median_nonzero > 10 AND spill > 0",
    }


def main() -> None:
    configure_console_encoding()
    parser = argparse.ArgumentParser(
        description="Benchmark skew và hiệu năng churn/entropy"
    )
    parser.add_argument(
        "--cleaned-root", type=Path, default=DEFAULT_CLEANED_ROOT
    )
    parser.add_argument(
        "--benchmark-root", type=Path, default=DEFAULT_BENCHMARK_ROOT
    )
    parser.add_argument(
        "--repo", action="append", default=[], help="Chọn repo (lặp lại)"
    )
    parser.add_argument("--start-week", default=None)
    parser.add_argument("--end-week", default=None)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--driver-memory", default="4g")
    parser.add_argument("--cores", type=int, default=0)
    parser.add_argument(
        "--measure-write",
        action="store_true",
        help="Chạy thêm variant optimized_write để đo file layout.",
    )
    parser.add_argument(
        "--run-salted",
        action="store_true",
        help="Chạy variant salted nếu cổng quyết định đạt.",
    )
    parser.add_argument(
        "--keep-output",
        action="store_true",
        help="Giữ Parquet benchmark sau khi đo.",
    )
    args = parser.parse_args()

    def _parse_week(value: str | None, name: str) -> str | None:
        if value is None:
            return None
        try:
            parsed = date.fromisoformat(value)
        except ValueError as exc:
            raise SystemExit(f"{name} phải có dạng YYYY-MM-DD") from exc
        if parsed.weekday() != 0:
            raise SystemExit(
                f"{name} phải là thứ Hai (week_start), nhận được {parsed}."
            )
        return parsed.isoformat()

    args.start_week = _parse_week(args.start_week, "--start-week")
    args.end_week = _parse_week(args.end_week, "--end-week")
    if (
        args.start_week
        and args.end_week
        and args.start_week > args.end_week
    ):
        raise SystemExit("--start-week phải <= --end-week")

    all_repos = list_cleaned_repos(args.cleaned_root)
    if args.repo:
        selected = {name.removeprefix("repo=") for name in args.repo}
        missing = selected - set(all_repos)
        if missing:
            raise SystemExit(
                "Không tìm thấy repo: " + ", ".join(sorted(missing))
            )
        repos = [name for name in all_repos if name in selected]
    else:
        repos = all_repos

    args.benchmark_root.mkdir(parents=True, exist_ok=True)
    master = "local[*]" if args.cores <= 0 else f"local[{args.cores}]"
    distribution = input_distribution(
        args.cleaned_root, args.start_week, args.end_week
    )
    print(
        f"Dataset: {distribution['rows']:,} dòng, "
        f"{distribution['partitions']:,} partition (repo, week), "
        f"{len(repos)} repo, "
        f"{distribution['min_week']} -> {distribution['max_week']}",
        flush=True,
    )

    runs: list[dict[str, Any]] = []
    for variant in ("baseline", "optimized"):
        for index in range(args.repeats):
            runs.append(
                run_once(
                    variant,
                    index,
                    repos,
                    args.cleaned_root,
                    args.benchmark_root,
                    args.driver_memory,
                    master,
                    start_week=args.start_week,
                    end_week=args.end_week,
                )
            )

    if args.measure_write:
        for write_variant in ("baseline_write", "optimized_write"):
            runs.append(
                run_once(
                    write_variant,
                    0,
                    repos,
                    args.cleaned_root,
                    args.benchmark_root,
                    args.driver_memory,
                    master,
                    start_week=args.start_week,
                    end_week=args.end_week,
                )
            )

    optimized_runs = [
        run for run in runs if run["variant"] == "optimized"
    ]
    gate = salting_gate(optimized_runs[0]) if optimized_runs else {
        "passes": False
    }
    if args.run_salted and gate.get("passes"):
        runs.append(
            run_once(
                "salted",
                0,
                repos,
                args.cleaned_root,
                args.benchmark_root,
                args.driver_memory,
                master,
                start_week=args.start_week,
                end_week=args.end_week,
            )
        )

    payload = {
        "generated_at": _utc_now(),
        "environment": _environment(),
        "dataset": distribution,
        "config": {
            "repeats": args.repeats,
            "repos": repos,
            "driver_memory": args.driver_memory,
            "master": master,
            "measure_write": args.measure_write,
            "run_salted": args.run_salted,
            "start_week": args.start_week,
            "end_week": args.end_week,
        },
        "variants": VARIANTS,
        "input_distribution": distribution["rows_per_repo_week"],
        "runs": runs,
        "salting_gate": gate,
        "conclusion": (
            "Đủ bằng chứng để cân nhắc salting."
            if gate.get("passes")
            else "Không đủ bằng chứng để dùng salting; giữ mặc định."
        ),
    }
    _write_json(args.benchmark_root / "_meta" / "benchmark.json", payload)
    print(json.dumps(payload["salting_gate"], ensure_ascii=False, indent=2))

    if not args.keep_output:
        for path in (args.benchmark_root / "output").glob("*"):
            shutil.rmtree(path, ignore_errors=True)


if __name__ == "__main__":
    main()

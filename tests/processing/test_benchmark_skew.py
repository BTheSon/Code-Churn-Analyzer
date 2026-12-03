"""Unit tests cho benchmark skew: thống kê, parse event log, cổng salting."""

import json
from pathlib import Path

from processing.benchmark_skew import (
    _percentile,
    _stats,
    parse_event_log,
    salting_gate,
)


def test_stats_percentile_and_nonzero_ratio() -> None:
    stats = _stats([0, 0, 0, 10, 20, 30])
    assert stats["count"] == 6
    assert stats["min"] == 0
    assert stats["median"] == 5
    assert stats["max"] == 30
    # max/median = 30/5 = 6, còn max/median các giá trị > 0 = 30/20 = 1.5.
    assert stats["max_median"] == 6
    assert stats["max_median_nonzero"] == 1.5
    assert stats["p95"] == 27.5


def test_stats_handles_empty_and_all_zero() -> None:
    assert _stats([])["median"] is None
    zero = _stats([0, 0, 0])
    assert zero["max_median"] is None
    assert zero["max_median_nonzero"] is None
    assert _percentile([5], 0.95) == 5.0


def _task(stage_id: int, duration: int, records: int, spill: int = 0) -> dict:
    return {
        "Event": "SparkListenerTaskEnd",
        "Stage ID": stage_id,
        "Task Metrics": {
            "Executor Run Time": duration,
            "Input Metrics": {"Records Read": records, "Bytes Read": records * 2},
            "Shuffle Read Metrics": {
                "Remote Bytes Read": 10,
                "Local Bytes Read": 5,
                "Total Records Read": 3,
            },
            "Shuffle Write Metrics": {
                "Shuffle Bytes Written": 7,
                "Shuffle Records Written": 2,
            },
            "Memory Bytes Spilled": spill,
            "Disk Bytes Spilled": spill,
            "JVM GC Time": 4,
        },
    }


def test_parse_event_log_aggregates_stage_and_overall(tmp_path: Path) -> None:
    events = [
        {
            "Event": "SparkListenerStageSubmitted",
            "Stage Info": {
                "Stage ID": 0,
                "Stage Name": "scan",
                "Number of Tasks": 2,
                "Submission Time": 1000,
            },
        },
        {
            "Event": "SparkListenerStageCompleted",
            "Stage Info": {
                "Stage ID": 0,
                "Stage Name": "scan",
                "Number of Tasks": 2,
                "Completion Time": 1500,
            },
        },
        _task(0, 100, 1000, spill=50),
        _task(0, 300, 3000, spill=0),
        "not-json",
        {"Event": "SparkListenerApplicationEnd", "Timestamp": 2000},
    ]
    path = tmp_path / "events_test"
    path.write_text(
        "\n".join(
            item if isinstance(item, str) else json.dumps(item)
            for item in events
        ),
        encoding="utf-8",
    )

    parsed = parse_event_log(path)
    stage = parsed["stages"][0]
    assert stage["stage_id"] == 0
    assert stage["name"] == "scan"
    assert stage["duration_ms"] == 500
    assert stage["num_tasks"] == 2
    assert stage["task_duration_ms"]["max"] == 300
    assert stage["input_records"]["sum"] == 4000
    assert stage["input_bytes"]["sum"] == 8000
    assert stage["shuffle_read_bytes"] == 30
    assert stage["shuffle_write_bytes"] == 14
    assert stage["memory_spill_bytes"] == 50
    assert stage["gc_ms"] == 8

    overall = parsed["overall"]
    assert overall["tasks"] == 2
    assert overall["stage_count"] == 1
    assert overall["shuffle_read_records"] == 6


def _optimized_run(
    durations: list[int], records: list[int], spill: int
) -> dict:
    stage = {
        "stage_id": 3,
        "name": "aggregate",
        "num_tasks": len(durations),
        "task_duration_ms": _stats(durations),
        "input_records": _stats(records),
        "memory_spill_bytes": spill,
        "disk_spill_bytes": 0,
    }
    return {"stages": [stage], "overall": {"tasks": len(durations)}}


def test_salting_gate_requires_duration_records_and_spill() -> None:
    # 10 task: 9 task 100ms, 1 task 5000ms => max/median(nonzero) = 50 > 3.
    durations = [100] * 9 + [5000]
    # 9 task 1000 record, 1 task 50000 record => 50 > 10.
    records = [1000] * 9 + [50000]
    passed = salting_gate(_optimized_run(durations, records, spill=1024))
    assert passed["passes"] is True
    assert passed["critical_stage_id"] == 3

    no_spill = salting_gate(_optimized_run(durations, records, spill=0))
    assert no_spill["passes"] is False

    even = salting_gate(
        _optimized_run([100] * 10, [1000] * 10, spill=1024)
    )
    assert even["passes"] is False

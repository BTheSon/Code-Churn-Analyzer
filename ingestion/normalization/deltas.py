"""Hỗ trợ đọc và parse các delta incremental từ ING-01 (DEC-29 / GAP-25).

Luồng xử lý:
1. Đọc ``<raw_root>/<repo_id>/extractor.state.json`` nếu tồn tại.
2. Lấy các run có ``mode == "incremental"`` và ``raw_path`` hợp lệ từ ``runs[]``.
3. Nếu có run incremental nhưng bootstrap Parquet thiếu dữ liệu → fail rõ
   (``IncrementalNormalizationError``), không tính LOC sai.
4. Với mỗi run incremental chưa được parse, gọi ``churn-parser`` xuất ra thư mục
   Parquet và checkpoint riêng theo ``run_id``.
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from typing import Any, Callable

PROJECT_ROOT = Path(__file__).resolve().parents[2]
PARSER_MANIFEST = PROJECT_ROOT / "ingestion" / "scripts" / "parser" / "Cargo.toml"

ParserRunner = Callable[[Path, str, Path, Path], None]


class IncrementalNormalizationError(RuntimeError):
    """Lỗi thiếu lịch sử bootstrap hoặc parse delta incremental thất bại."""


def _resolve_path(raw_path: str) -> Path:
    candidate = Path(raw_path)
    if candidate.is_absolute():
        return candidate
    return PROJECT_ROOT / candidate


def _find_parser_binary() -> Path | None:
    target_dir = PROJECT_ROOT / "ingestion" / "scripts" / "parser" / "target"
    for profile in ("release", "debug"):
        for exe_name in ("churn-parser.exe", "churn-parser"):
            candidate = target_dir / profile / exe_name
            if candidate.is_file():
                return candidate
    return None


def default_parser_runner(
    raw_file: Path,
    repo_id: str,
    output_root: Path,
    checkpoint_root: Path,
) -> None:
    """Gọi Rust churn-parser với output/checkpoint riêng cho một delta run."""

    output_root.mkdir(parents=True, exist_ok=True)
    checkpoint_root.mkdir(parents=True, exist_ok=True)
    binary = _find_parser_binary()
    if binary is not None:
        argv = [
            str(binary),
            "--raw",
            str(raw_file),
            "--repo-id",
            repo_id,
            "--output-root",
            str(output_root),
            "--checkpoint-root",
            str(checkpoint_root),
            "--no-resume",
        ]
    else:
        argv = [
            "cargo",
            "run",
            "--release",
            "--manifest-path",
            str(PARSER_MANIFEST),
            "--",
            "--raw",
            str(raw_file),
            "--repo-id",
            repo_id,
            "--output-root",
            str(output_root),
            "--checkpoint-root",
            str(checkpoint_root),
            "--no-resume",
        ]

    proc = subprocess.run(argv, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or "").strip().splitlines()
        reason = detail[-1] if detail else f"exit={proc.returncode}"
        raise IncrementalNormalizationError(
            f"[{repo_id}] churn-parser thất bại cho delta {raw_file}: {reason}"
        )


def _write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def prepare_delta_parquet_dirs(
    repo_id: str,
    bootstrap_repo_dir: Path,
    *,
    raw_root: Path,
    delta_parquet_root: Path,
    delta_checkpoint_root: Path,
    has_bootstrap_data: bool,
    parser_runner: ParserRunner | None = None,
    force_parse_deltas: bool = False,
) -> list[Path]:
    """Đọc extractor.state.json và trả về danh sách thư mục Parquet delta theo thứ tự."""

    state_path = raw_root / repo_id / "extractor.state.json"
    if not state_path.is_file():
        return []

    try:
        state = json.loads(state_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise IncrementalNormalizationError(
            f"[{repo_id}] Không đọc được extractor.state.json tại {state_path}: {exc}"
        ) from exc

    runs = state.get("runs") or []
    inc_runs = [
        run for run in runs if run.get("mode") == "incremental" and run.get("raw_path")
    ]
    if not inc_runs:
        return []

    if not has_bootstrap_data:
        raise IncrementalNormalizationError(
            f"[{repo_id}] Có {len(inc_runs)} delta incremental nhưng thiếu dữ liệu bootstrap "
            f"Parquet tại {bootstrap_repo_dir}; cần chạy bootstrap parser trước."
        )

    runner = parser_runner or default_parser_runner
    delta_dirs: list[Path] = []
    for idx, run in enumerate(inc_runs):
        run_id = str(run.get("run_id") or f"delta-{idx:04d}")
        raw_file = _resolve_path(str(run["raw_path"]))
        if not raw_file.is_file():
            raise IncrementalNormalizationError(
                f"[{repo_id}] Thiếu file delta raw cho run {run_id}: {raw_file}"
            )

        run_out_root = delta_parquet_root / repo_id / f"run={run_id}"
        run_ckpt_root = delta_checkpoint_root / repo_id / f"run={run_id}"
        marker_path = run_out_root / "parsed.json"
        expected_size = raw_file.stat().st_size

        already_parsed = False
        if marker_path.is_file() and not force_parse_deltas:
            try:
                marker = json.loads(marker_path.read_text(encoding="utf-8"))
                already_parsed = (
                    marker.get("run_id") == run_id
                    and marker.get("raw_size_bytes") == expected_size
                )
            except (OSError, json.JSONDecodeError):
                already_parsed = False

        if not already_parsed:
            runner(raw_file, repo_id, run_out_root, run_ckpt_root)
            _write_json(
                marker_path,
                {
                    "run_id": run_id,
                    "raw_path": str(raw_file),
                    "raw_size_bytes": expected_size,
                },
            )

        delta_repo_dir = run_out_root / f"repo={repo_id}"
        if delta_repo_dir.is_dir():
            delta_dirs.append(delta_repo_dir)

    return delta_dirs

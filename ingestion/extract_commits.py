#!/usr/bin/env python3
"""
Trích xuất bản ghi cấp tệp (file_changes) từ các git mirror theo schema Bảng 2.11.

- Đọc repos.yaml (path_repos + repositories[enabled]).
- Mỗi repo: `git log --all --reverse --numstat` (1 lần duyệt, stream, không nạp cả log vào RAM).
- Mỗi commit chỉ xuất hiện 1 lần (git log --all tự loại trùng giữa các branch/ref).
- Sắp xếp tăng dần theo committed_at (UTC) bằng external merge sort -> RAM bị chặn trên.
- Xuất JSONL (JSONEachRow) mỗi repo 1 file: tương thích ClickHouse / Kafka.
- Chạy song song nhiều repo bằng ProcessPoolExecutor.

Chỉ dùng thư viện chuẩn + PyYAML.
"""
from __future__ import annotations

import argparse
import heapq
import json
import logging
import os
import re
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path

import yaml

SCHEMA_VERSION = 1
RS, US = "\x1e", "\x1f"
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

# ---------------------------------------------------------------- bộ lọc nhiễu
# Chỉnh các hằng số này cho khớp "quy tắc ingestion" trong tài liệu thiết kế.
NOISE_SUFFIXES = (
    ".lock", ".min.js", ".min.css", ".map", ".svg",
    ".png", ".jpg", ".jpeg", ".gif", ".ico", ".bmp", ".webp",
    ".woff", ".woff2", ".ttf", ".otf", ".eot",
    ".pdf", ".zip", ".gz", ".tar", ".jar", ".bin", ".so", ".dll", ".exe",
)
NOISE_FILES = {
    "package-lock.json", "yarn.lock", "pnpm-lock.yaml", "poetry.lock",
    "cargo.lock", "go.sum", "composer.lock", "gemfile.lock",
}
NOISE_DIRS = {"node_modules", "vendor"}

BUGFIX_RE = re.compile(
    r"\b(fix(es|ed|ing)?|bug(s|fix)?|hotfix|defect|crash(es)?|regression|"
    r"fault|leak|overflow|race condition)\b",
    re.IGNORECASE,
)


@lru_cache(maxsize=1 << 18)
def _dir_is_noise(d: str) -> bool:
    return any(seg in NOISE_DIRS for seg in d.split("/"))


def is_noise(path: str) -> bool:
    low = path.lower()
    if low.endswith(NOISE_SUFFIXES):
        return True
    d, _, base = low.rpartition("/")
    if base in NOISE_FILES:
        return True
    return bool(d) and _dir_is_noise(d)


# ---------------------------------------------------------------- tiện ích
def iso_utc(ts: int) -> str:
    return (EPOCH + timedelta(seconds=ts)).strftime("%Y-%m-%dT%H:%M:%SZ")


def repo_slug(clone_url: str, fallback: str) -> str:
    m = re.search(r"[:/]([^/:]+)/([^/]+?)(?:\.git)?/?$", clone_url or "")
    return f"{m.group(1)}/{m.group(2)}" if m else fallback


def is_git_dir(p: Path) -> bool:
    return (p / "HEAD").is_file() and (p / "objects").is_dir()


def resolve_git_dir(root: Path, repo: dict) -> Path | None:
    name = repo["name"]
    candidates = [root / name, root / f"{name}.git"]
    if repo.get("local_path"):
        lp = Path(repo["local_path"])
        candidates += [lp, root / lp, root / lp.name]
    for c in candidates:
        if is_git_dir(c):
            return c
        if is_git_dir(c / ".git"):
            return c / ".git"
    return None


# ---------------------------------------------------------------- xử lý 1 repo
def process_repo(task: tuple) -> dict:
    name, slug, git_dir, out_path, opts = task
    git_dir, out_path = Path(git_dir), Path(out_path)
    log = logging.getLogger(name)
    t0 = time.time()

    use_filter = opts["noise_filter"]
    use_bugfix = opts["bugfix_heuristic"]
    chunk_size = opts["chunk_size"]
    updated_at = opts["updated_at"]

    cmd = [
        opts["git"],
        "-c", "core.quotepath=false",
        "-c", "i18n.logOutputEncoding=UTF-8",
        "-c", "safe.directory=*",
        "--git-dir", str(git_dir),
        "log", "--all", "--reverse", "--no-merges", "--no-renames", "--no-color",
        "--numstat",
        f"--format={RS}%H{US}%ct{US}%an{US}%ae{US}%s",
    ]

    loc: dict[str, int] = {}
    buf: list[tuple[int, int, str]] = []
    chunks: list[Path] = []
    seq = n_commits = n_records = n_skipped = 0
    cur = None

    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_out = out_path.with_suffix(out_path.suffix + ".tmp")

    def flush(tmpdir: str) -> None:
        buf.sort()
        p = Path(tmpdir) / f"chunk_{len(chunks):04d}.txt"
        with open(p, "w", encoding="utf-8", newline="\n") as f:
            f.writelines(f"{ts:012d}\t{sq:012d}\t{js}\n" for ts, sq, js in buf)
        chunks.append(p)
        buf.clear()

    with tempfile.TemporaryDirectory(dir=out_path.parent, prefix=f".tmp_{name}_") as tmpdir, \
            tempfile.TemporaryFile() as err:
        proc = subprocess.Popen(
            cmd, stdout=subprocess.PIPE, stderr=err,
            text=True, encoding="utf-8", errors="replace", bufsize=1 << 20,
        )
        ts_i = 0
        for line in proc.stdout:  # type: ignore[union-attr]
            c = line[0]
            if c == RS:
                parts = line[1:].rstrip("\n").split(US, 4)
                if len(parts) < 5:
                    cur = None
                    continue
                h, ts, an, ae, subj = parts
                ts_i = int(ts)
                n_commits += 1
                is_bug = bool(BUGFIX_RE.search(subj)) if use_bugfix else None
                cur = (h, iso_utc(ts_i), an, ae.strip().lower(), is_bug)
                if n_commits % 100_000 == 0:
                    log.info("%s: %d commits, %d records (%.0fs)",
                             slug, n_commits, n_records, time.time() - t0)
            elif c == "\n" or cur is None:
                continue
            else:
                parts = line.rstrip("\n").split("\t", 2)
                if len(parts) < 3:
                    continue
                a, d, path = parts
                if a == "-":  # file nhị phân
                    n_skipped += 1
                    continue
                if path[0] == '"' and path[-1] == '"':
                    path = path[1:-1]
                if use_filter and is_noise(path):
                    n_skipped += 1
                    continue
                a, d = int(a), int(d)
                v = loc.get(path, 0) + a - d
                if v < 0:
                    v = 0
                loc[path] = v
                seq += 1
                n_records += 1
                js = json.dumps(
                    {
                        "repo": slug,
                        "commit_hash": cur[0],
                        "file_path": path,
                        "committed_at": cur[1],
                        "author_name": cur[2],
                        "author_email": cur[3],
                        "added_lines": a,
                        "deleted_lines": d,
                        "loc_after": v,
                        "is_bugfix": cur[4],
                        "churn_type": None,
                        "schema_version": SCHEMA_VERSION,
                        "updated_at": updated_at,
                    },
                    ensure_ascii=False, separators=(",", ":"),
                )
                buf.append((ts_i, seq, js))
                if len(buf) >= chunk_size:
                    flush(tmpdir)

        rc = proc.wait()
        if rc != 0:
            err.seek(0)
            msg = err.read().decode("utf-8", "replace")[-2000:]
            raise RuntimeError(f"git log lỗi ({rc}) ở {slug}: {msg}")

        # ---- ghi ra file đã sắp xếp theo committed_at (rồi theo thứ tự lịch sử)
        with open(tmp_out, "w", encoding="utf-8", newline="\n") as out:
            if not chunks:
                buf.sort()
                out.writelines(js + "\n" for _, _, js in buf)
            else:
                if buf:
                    flush(tmpdir)
                files = [open(p, "r", encoding="utf-8", newline="\n") for p in chunks]
                try:
                    for line in heapq.merge(*files):
                        out.write(line.split("\t", 2)[2])
                finally:
                    for f in files:
                        f.close()
    os.replace(tmp_out, out_path)
    elapsed = time.time() - t0
    log.info("%s: xong %d commits, %d records -> %s (%.0fs)",
             slug, n_commits, n_records, out_path, elapsed)
    return {"repo": slug, "commits": n_commits, "records": n_records,
            "skipped": n_skipped, "seconds": round(elapsed, 1), "output": str(out_path)}


# ---------------------------------------------------------------- main
def main() -> int:
    ap = argparse.ArgumentParser(description="Trích xuất file_changes từ git mirror.")
    ap.add_argument("config", help="đường dẫn repos.yaml")
    ap.add_argument("-o", "--out-dir", default="output", help="thư mục xuất (mặc định: output)")
    ap.add_argument("--root", help="ghi đè path_repos trong YAML")
    ap.add_argument("--only", help="chỉ chạy các repo này, ngăn cách bằng dấu phẩy")
    ap.add_argument("-w", "--workers", type=int, default=3, help="số repo chạy song song")
    ap.add_argument("--chunk-size", type=int, default=300_000,
                    help="số bản ghi tối đa giữ trong RAM trước khi spill ra đĩa")
    ap.add_argument("--no-noise-filter", action="store_true", help="tắt bộ lọc nhiễu")
    ap.add_argument("--bugfix-heuristic", action="store_true",
                    help="gán is_bugfix bằng regex trên commit message (nhãn proxy); mặc định để null")
    ap.add_argument("--git", default="git", help="đường dẫn git")
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                        stream=sys.stderr)

    with open(args.config, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    root = Path(args.root or cfg["path_repos"])
    only = {s.strip() for s in args.only.split(",")} if args.only else None
    out_dir = Path(args.out_dir)
    updated_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    opts = {
        "git": args.git,
        "noise_filter": not args.no_noise_filter,
        "bugfix_heuristic": args.bugfix_heuristic,
        "chunk_size": args.chunk_size,
        "updated_at": updated_at,
    }

    tasks = []
    for repo in cfg.get("repositories", []):
        if not repo.get("enabled", True):
            continue
        if only and repo["name"] not in only:
            continue
        git_dir = resolve_git_dir(root, repo)
        if git_dir is None:
            logging.error("Không tìm thấy git mirror của %s trong %s", repo["name"], root)
            continue
        slug = repo_slug(repo.get("clone_url", ""), repo["name"])
        out_path = out_dir / f"{slug.replace('/', '__')}.jsonl"
        tasks.append((repo["name"], slug, str(git_dir), str(out_path), opts))

    if not tasks:
        logging.error("Không có repo nào để xử lý.")
        return 1

    results, failed = [], 0
    workers = max(1, min(args.workers, len(tasks)))
    with ProcessPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(process_repo, t): t[1] for t in tasks}
        for fut in as_completed(futs):
            try:
                results.append(fut.result())
            except Exception as e:  # noqa: BLE001
                failed += 1
                logging.error("%s thất bại: %s", futs[fut], e)

    print(json.dumps(results, indent=2, ensure_ascii=False))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
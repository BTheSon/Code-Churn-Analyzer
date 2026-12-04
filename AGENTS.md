# AGENTS.md

## What is actually implemented

The root `README.md` is the **target design** (Git -> Kafka -> Spark streaming/MLlib -> ClickHouse -> FastAPI -> React). The code today is a **batch Parquet pipeline**; do not assume Kafka, streaming, MLlib, or ClickHouse writes exist:

- `ingestion/` - clone bare mirrors -> raw `git log` -> Rust `churn-parser` -> Parquet.
- `processing/` - Spark batch LOC, cleaning, weekly churn/entropy metrics, reports, benchmarks.
- `storage/clickhouse/init.sql` - DDL only; no job executes it.
- `api/app/main.py` - only `GET /health`; reads ClickHouse.
- `frontend/src` - Vite/React scaffold; no API calls yet.

`ingestion/README.md`, `processing/README.md`, `ingestion/scripts/parser/README.md`, and `deploy/README.md` describe the code accurately. Trust them over the root README.

## Commands (PowerShell, from repo root unless noted)

### Tests

```powershell
.\processing\.venv\Scripts\python.exe -m pytest tests -q
.\processing\.venv\Scripts\python.exe -m pytest tests\processing\test_entropy.py -q
.\processing\.venv\Scripts\python.exe -m pytest "tests\processing\test_metrics.py::test_repo_name_validation" -q
cargo test --manifest-path ingestion\scripts\parser\Cargo.toml
```

- Full suite: 34 tests, about 4 minutes (Spark tests). Spark temp dirs are `data/_spark_tmp_test_*` and `data/_spark_warehouse_test_*`.
- **Use the `processing` venv for Python tests.** Its `pyvenv.cfg` has `include-system-site-packages = true`: it inherits global `pyspark`/`pandas`/`pyarrow` and adds `PyYAML`. Plain `python -m pytest` fails on `No module named 'yaml'`; `ingestion\.venv` lacks PySpark/pandas. If you recreate `processing/.venv` without system site packages, also install `pandas` and `pyarrow` (`requirements.txt` omits them).
- `tests/integration/test_metrics_sqlite.py` self-skips unless `data/cleaned/file_changes/repo=sqlite_sqlite` and `data/metrics/file_week` exist.

### Ingestion (separate venv)

```powershell
.\ingestion\.venv\Scripts\python.exe -m ingestion.scripts.clone_repos
.\ingestion\.venv\Scripts\python.exe -m ingestion.scripts.extract_commits --repo Sqlite
cargo run --release --manifest-path ingestion\scripts\parser\Cargo.toml -- --config config\repos.yaml --repo Sqlite
```

`config/repos.yaml` enables very large repos (linux, firefox, llvm-project, tensorflow...). Pass `--repo Sqlite` for smoke runs; never run full ingestion casually.

### Processing

```powershell
$py = ".\processing\.venv\Scripts\python.exe"
& $py -m processing.loc
& $py -m processing.cleaning
& $py -m processing.build_metrics
& $py -m processing.report_data
```

Always invoke as `python -m processing.<module>` **from the repo root**; direct `python processing/loc.py` breaks `from processing...` imports. Order is: `loc` -> `cleaning` -> `build_metrics` -> `report_data`. `verify_loc`, `verify_metrics`, `benchmark_skew`, and `benchmark_layout` are optional side checks.

### API

```powershell
cd api
.\.venv\Scripts\python.exe -m uvicorn app.main:app --reload
```

Reads `CLICKHOUSE_HOST`, `CLICKHOUSE_HTTP_PORT`, `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`, `CLICKHOUSE_DB`, `PIPELINE_STALE_AFTER_MINUTES`. Returns HTTP 503 when ClickHouse or the expected tables are unavailable.

### Frontend

```powershell
cd frontend
npm run dev
npm run build   # tsc && vite build
```

No lint or test scripts. TypeScript is strict with `noUnusedLocals` and `noUnusedParameters`. `frontend/dist` is generated; do not edit it.

### Infra

```powershell
Copy-Item deploy/.env.example deploy/.env   # optional
docker compose --project-directory deploy --profile core up -d
```

Kafka topic `commits.raw` must be created manually. `storage/clickhouse/init.sql` is not mounted or applied automatically.

## Data contracts that break things

- `repo_id` is derived from `clone_url` as `owner_name` (for example `sqlite_sqlite`), not from the `name` field. It names raw dirs, checkpoints, `repo=` partitions, and the `repo` column.
- Parquet layout: `data/parquet/repo=<repo_id>/year=YYYY/week_start=YYYY-MM-DD/{commits,file_changes}/*.parquet`. `week_start` is Monday in UTC; `year` comes from `week_start`.
- Parser leaves `loc_after`, `is_bugfix`, `churn_type` as NULL. `loc_after` is computed only by `processing.loc` via the first-parent chain.
- NULL in `added_lines`/`deleted_lines` means **binary**, not zero. Never replace NULL with 0 for `churn_rel`, `entropy_raw`, or `entropy_norm`.
- `build_metrics` scoped runs (`--start-week`/`--end-week`, which must be Mondays) replace only selected `file_week` partitions, but entropy is recomputed for the repo's full history.
- `loc` skips repos with an existing `_SUCCESS` unless `--force`; full `build_metrics` writes to `_staging` before swapping outputs.
- ClickHouse DDL uses `committed_at`, `file_week_metrics`, `file_week_risk`, and `daily_activity`, while processing emits `author_date`, `file_week`, and `repo_week_entropy`. No loader bridges them; do not patch one side casually.
- `path_repos` in `config/repos.yaml` is unused; `local_path` is the source of truth. The parser's `repository_path`/`raw_output_path`/`stderr_log_path` overrides are only for single-repo runs.
- `ingestion/models.py` and `ingestion/numstat_parser.py` are legacy: only `tests/test_numstat_parser.py` uses them. Do not rewire them into the main pipeline.

## Environment gotchas

- Root `README.md` is **UTF-16LE** (BOM `FF FE`), so the `read` tool reports it as binary. Read it with `Get-Content README.md` or convert it first. Other READMEs and `docs/` are UTF-8.
- Create Spark sessions only through `processing.spark.create_spark_session`. It pins local temp/warehouse dirs under `data/_spark*`, sets `SPARK_LOCAL_IP=127.0.0.1`, and uses UTC.
- `data/` is fully gitignored. Generated Parquet, LOC, cleaned data, metrics, reports, checkpoints, and test scratch space live there; never commit them.
- Docs, code comments, CLI text, and user-facing errors are in Vietnamese. Keep that style when editing existing files.
- There is no CI, linter, formatter, or typecheck config. Verification is the pytest suite, `cargo test`, and `npm run build`.
- Parser upgrades change `parser_version` and reject old checkpoints with exit 2; use a fresh `checkpoint_root` or re-run instead of deleting checkpoint files ad hoc.

## References

- `ingestion/README.md` - extraction, raw format, parser, checkpoints.
- `processing/README.md` - module order, formulas, CLI flags, invariants.
- `ingestion/scripts/parser/README.md` - Rust parser internals and exit codes.
- `deploy/README.md` - Kafka/ClickHouse setup and topic creation.
- `docs/ghi_chu_ky_thuat.md` - decisions and open technical questions.
- `.opencode/skills/simplify-code-preserve-logic/SKILL.md` - required workflow for behavior-preserving refactors.

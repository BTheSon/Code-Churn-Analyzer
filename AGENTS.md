# AGENTS.md

## 1. Project context

The root `README.md` describes the project structure and pipeline:

`Git → Kafka → Spark Streaming / Batch / MLlib → ClickHouse → FastAPI → React`

**Current implementation status:**

- `ingestion/`: bare Git mirrors, raw git logs (`git log --numstat -z`), Rust `churn-parser`, PySpark LOC reconstruction/cleaning (`ingestion/normalization/`), and Kafka producer (`ingestion/kafka_producer/`).
- `processing/`: Spark Structured Streaming (`processing/streaming/` Kafka `commits.raw` → ClickHouse `file_changes`), scoped weekly metrics (`processing/metrics_job/`), and batch MLlib pipeline (`processing/ml/`: `ML-01..ML-04`).
- `storage/clickhouse/`: ClickHouse DDL (`init.sql`: 5 analysis tables + `daily_activity_mv` + `_sync_ledger`) and idempotent sink (`storage/clickhouse/sink/`).
- `tools/ch_sync/`: batch Parquet-to-ClickHouse sync tool with manifest and checksums.
- `api/`: FastAPI read-only service with 7 `GET` endpoints reading ClickHouse (`api/app/main.py`).
- `frontend/`: React + TypeScript MVVM dashboard (`frontend/src/`) with mock and HTTP API adapters.

## 2. Investigation and decision rules

No project source is automatically authoritative. This includes `AGENTS.md`, READMEs, design documents, source code, tests, and previous agent notes.

Before making changes:

- Inspect the relevant code, configuration, documentation, and contracts.
- Distinguish current implementation from intended design.
- Verify assumptions instead of trusting documentation or code blindly.
- Do not silently resolve contradictions by choosing one source.

**Ask the user before proceeding when an unresolved issue affects architecture, system behavior, shared contracts, data compatibility, or cross-module integration.**

When asking:
1. Identify the conflicting evidence and its location.
2. Explain the technical consequences of the available options.
3. Give a recommendation when justified.
4. Wait for the user's decision before implementing the affected change.

Mark unresolved decisions as `UNRESOLVED` or `AWAITING_USER_DECISION`.

Independent work may continue while an unrelated decision is pending. Do not invent assumptions to bypass a blocker.

After approval, record the decision in the appropriate shared documentation so future sessions follow it.

## 3. Implementation rules

- Follow the assigned task scope and acceptance criteria.
- Do not assume another agent's work exists; inspect the repository.
- Prefer integration through documented, approved contracts rather than implementation details from previous sessions.
- Do not silently change shared schemas, metric definitions, or interfaces.
- Avoid unrelated changes and preserve existing behavior unless explicitly required.
- Do not introduce target architecture components unless the task requires them and the necessary decisions are approved.
- Inspect the working tree before editing shared files. Do not overwrite another session's changes.
- Report blockers instead of fabricating dependencies or claiming incomplete work is done.

## 4. Critical data invariants

- `repo_id` comes from `clone_url` as `owner_name`, not the repository `name`.
- Parquet partitions use `repo=<repo_id>/year=YYYY/week_start=YYYY-MM-DD`; `week_start` is Monday in UTC.
- Parser output leaves `loc_after`, `is_bugfix`, and `churn_type` as NULL. LOC is reconstructed by `processing.loc` using the first-parent chain.
- NULL `added_lines` / `deleted_lines` means binary, not zero. Do not replace it with zero without an approved semantic decision.
- `build_metrics` scoped runs replace selected `file_week` partitions, but entropy is recomputed over the repository's full history.
- ClickHouse DDL and processing/sync schemas align through `storage/clickhouse/sink` and `docs/agent-tasks/data-pipeline/03-decision-log.md`. Do not modify either side independently without checking shared contracts.

For details, consult the relevant module documentation, `docs/Phan_tich_thiet_ke_he_thong.md`, and `docs/agent-tasks/data-pipeline/03-decision-log.md`.

## 5. Environment and verification

- Use `processing/.venv` for Python tests; use `ingestion/.venv` for ingestion commands.
- Run processing modules from the repository root using `python -m processing.<module>`.
- Create Spark sessions through `processing.spark.create_spark_session`.
- Do not run full ingestion casually; configured repositories include very large projects.
- `data/` is gitignored and contains generated data, checkpoints, and test scratch space. Do not commit or casually delete it.
- Parser version changes can invalidate old checkpoints. Inspect compatibility and recovery implications before changing parser/checkpoint behavior.
- `frontend/dist` is generated; do not edit it manually.
- Root `README.md` is UTF-16LE. Preserve its encoding when editing.
- Documentation, comments, CLI text, and user-facing errors should follow the repository's Vietnamese language convention.

Run the narrowest relevant verification first. Use the full test suite or broader checks when the change affects shared behavior or multiple modules. Never claim a check passed unless it was actually executed.

Consult module READMEs for exact commands and environment requirements.

## 6. Required references

Read only the references relevant to the assigned task:

- `ingestion/README.md` — ingestion, parser, raw data, checkpoints.
- `processing/README.md` — processing order, formulas, CLI, invariants.
- `ingestion/scripts/parser/README.md` — Rust parser internals.
- `deploy/README.md` — Kafka and ClickHouse setup.
- `docs/Phan_tich_thiet_ke_he_thong.md` — single authoritative system analysis, design, and test specification.
- `.opencode/skills/simplify-code-preserve-logic/SKILL.md` — required workflow for behavior-preserving refactors.

Task-specific Markdown contracts and acceptance criteria must also be read when referenced by the assigned task.

Do not copy entire design documents into task files. Reference the smallest relevant sections instead.

## 7. Frontend & API specification

The authoritative design and API endpoint specification for the dashboard and read-only API is `docs/Phan_tich_thiet_ke_he_thong.md` (§2.6 and §3.4.2), along with module guides in `frontend/README.md` and `api/README.md`.

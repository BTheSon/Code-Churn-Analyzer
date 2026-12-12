# SYNC-01 — Hidden Parquet → ClickHouse Sync

## 1. Objective

Xây dựng tool ẩn `tools/ch_sync` để đồng bộ Parquet có sẵn hoặc mới tạo vào ClickHouse cho PTTK dùng, mà không tính lại metric và không thay thế direct Spark writer.

## 2. Background

Hai dự án dùng chung dữ liệu tính toán nhưng khác storage:

- PTTK dùng ClickHouse.
- Big Data dùng Parquet.

`tools/ch_sync` là cầu nối vận hành:

- Bootstrap ClickHouse từ `data/cleaned`/`data/metrics` hiện có.
- Backfill một repo/khoảng tuần.
- Đồng bộ Parquet do Big Data hoặc job mới tạo.
- Không tính churn/entropy/risk; chỉ map + load.

Tool dùng `storage.clickhouse.sink` (CH-01) để idempotency.

## 3. Source of Truth

- `docs/ghi_chu_ky_thuat.md` §1.3 (worker độc lập), §1.4 (Parquet không phải storage PTTK), §5.2.
- `docs/Phan_tich_thiet_ke_he_thong.md` §2.3.3, §2.4.2.
- `contracts/parquet-sync-contract.md`.
- `contracts/clickhouse-schema-contract.md`.
- `contracts/clickhouse-sink-contract.md`.
- `03-decision-log.md` DEC-09..DEC-14.

## 4. Current State

**Existing files**

- `data/cleaned/file_changes/` (batch output).
- `data/metrics/file_week/`, `data/metrics/repo_week_entropy/`.
- `processing/build_metrics.py` xuất các dataset này.
- `storage/clickhouse/init.sql` (DDL).
- Không có `tools/ch_sync`.

**Existing behavior**

- Parquet đã có thể đọc bằng Spark/pandas.
- Chưa có loader vào ClickHouse.
- `init.sql` chưa mount.

**Unknowns**

- Đường dẫn Parquet risk tương lai.
- Format manifest (JSON) có cần sidecar tự sinh không.
- Cách tính checksum thư mục Parquet.

## 5. Scope

- Tạo `tools/ch_sync/`:
  - CLI `python -m tools.ch_sync`.
  - Manifest loader.
  - Registry YAML.
  - Parquet adapter (đọc schema, cột).
  - Mapping logical → ClickHouse.
  - `source_version`/`batch_id`.
  - Gọi `ClickHouseSink`.
  - `--dry-run`, `--force`, `--rebuild-daily-activity`.
- Hỗ trợ dataset:
  - cleaned file_changes;
  - file_week;
  - repo_week_entropy;
  - risk (khi có).
- Test với Parquet fixture nhỏ, mock CH hoặc container.
- README cho tool.

## 6. Out of Scope

- Tính metric.
- Join `commits` để gán `is_bugfix`.
- Sửa Parquet nguồn.
- Kafka/Git.
- API/UI.
- Thay đổi DDL/sink (CH-01).

## 7. Input Contract

- Manifest theo `parquet-sync-contract.md` §3.
- Hoặc CLI dataset + scope + `--source-version`.
- Registry theo §4.
- Parquet datasets hiện có.

## 8. Output Contract

- Rows trong ClickHouse theo schema contract.
- Ledger/staging qua sink.
- Không tạo bảng phân tích mới ngoài registry/DDL.
- Exit code 0/1/2/3.
- Log kế hoạch/row counts.

## 9. Functional Requirements

1. Validate manifest/CLI.
2. Resolve dataset path + registry.
3. Đọc Parquet schema; kiểm tra cột bắt buộc.
4. Map cột (`author_date` → `committed_at`).
5. Tính `batch_id` deterministic.
6. Kiểm tra `source_version` với ledger; từ chối cũ.
7. Chọn mode:
   - `file_changes`: append/upsert/replace.
   - metrics/entropy/risk: replace.
8. Gọi sink; commit/fail ledger.
9. Rebuild daily_activity nếu cần.
10. `--dry-run` in kế hoạch, không ghi.
11. `--force` ghi đè có log.
12. Hỗ trợ dataset mới qua registry.

## 10. Technical Constraints

- Không import `processing`/`ingestion`/`api`.
- Không chứa công thức metric.
- Không đọc Kafka/Git.
- Không sửa file nguồn.
- Không ghi nếu thiếu cột bắt buộc.
- Không ghi 0 thay NULL.
- Không chạy hai instance cùng scope.
- Đường dẫn Parquet dùng POSIX nội bộ.
- Không log secret.

## 11. Integration Requirements

- CH-01 sink.
- MET-01/ML-04 Parquet output (nếu có).
- STR-01 direct writer: serialize theo scope; `source_version`.
- API không bị ảnh hưởng.

## 12. Error Handling and Recovery

| Tình huống | Hành vi |
|---|---|
| Manifest thiếu/sai | Exit 2 |
| Parquet thiếu | Exit 1 |
| Cột bắt buộc thiếu | Fail batch |
| Checksum sai | Fail |
| Source cũ | `STALE_SOURCE`, exit 3 |
| Writer busy | `WRITER_BUSY`, exit 3 |
| CH lỗi giữa batch | Ledger failed; rerun |
| Batch committed | Skip, exit 0 |
| Scope thiếu cho replace | Fail |

## 13. GAPs and Open Decisions

- **GAP-21 (RESOLVED):** Parquet cũ thiếu manifest → bắt buộc `--source-version`; nếu không có, từ chối.
- **GAP-22 (RESOLVED):** serialize/`--force`.
- **GAP-10..13:** loader ghi NULL nếu cột thiếu; không quyết định công thức.
- **GAP-06:** không gán label; `is_bugfix` NULL nếu Parquet thiếu.
- **GAP-17:** risk Parquet do ML-04 quy định.

## 14. Acceptance Criteria

- [ ] CLI chạy `--dry-run` với Parquet hiện có.
- [ ] Load `file_changes` từ `data/cleaned` vào CH.
- [ ] Load `file_week`/`repo_week_entropy`.
- [ ] Cùng manifest hai lần → skip/không nhân đôi.
- [ ] Crash giả lập → rerun an toàn.
- [ ] `source_version` cũ → `STALE_SOURCE`.
- [ ] Thiếu cột bắt buộc → fail.
- [ ] Cột optional thiếu → NULL.
- [ ] Dataset mới qua registry.
- [ ] Không tính metric.
- [ ] Test fixture + mock/container.

## 15. Definition of Done

- Code + registry + manifest example + README.
- Test chạy được.
- Handoff ghi:
  - dataset hỗ trợ,
  - manifest/registry,
  - batch/source version,
  - lệnh chạy,
  - test,
  - GAP.
- Không sửa DDL/sink (CH-01).

## 16. Handoff Requirements

- File thay đổi.
- Manifest/registry format.
- CLI + exit code.
- Test fixture.
- Cách chạy bootstrap/backfill.
- Contract status.

## 17. Context for a Fresh Coding Session

Bạn đang viết tool ẩn Parquet → ClickHouse. Đọc `contracts/parquet-sync-contract.md`, `contracts/clickhouse-sink-contract.md`, `contracts/clickhouse-schema-contract.md`, `processing/README.md` §4. Tool chỉ map/load, không tính metric, không import `processing`. Dùng sink của CH-01. Parquet hiện có ở `data/cleaned` và `data/metrics`. Nếu thiếu manifest, yêu cầu `--source-version`.


## 18. Handoff — SYNC-01 (2026-12-10)

**Outcome:** `COMPLETED` — tool `tools/ch_sync` map + load Parquet có sẵn vào
ClickHouse qua sink CH-01; unit test với Parquet fixture + fake ClickHouse và
dry-run trên dữ liệu thật đều chạy được. Không còn GAP blocking.

### GAP preflight (DEC-16)

| GAP | Trạng thái | Ảnh hưởng AC | Blocking? | Cần quyết định | Phần độc lập |
|---|---|---|---|---|---|
| GAP-21 | RESOLVED (DEC-11) | bắt buộc `--source-version`/manifest | Không | — | Toàn bộ tool |
| GAP-22 | RESOLVED (DEC-14) | `--force`, writer-busy/stale | Không | — | Toàn bộ tool |
| GAP-10 | OPEN | `delete_ratio` | Không (loader ghi NULL) | Thuộc MET-01 | Không map cột, để NULL |
| GAP-13 | RESOLVED (DEC-18) | entropy NULL | Không | — | Load nguyên giá trị |
| GAP-06 | OPEN | `is_bugfix` | Không | Thuộc ML-02 | Không gán label; NULL nếu thiếu |
| GAP-17 | RESOLVED (DEC-19) | risk artifact | Không | ML-04 quy định path | Registry entry `file_week_risk` để sẵn |

Kết luận: không có GAP `AFFECTED_BLOCKING`; GAP-10/06 là non-blocking trong phạm vi loader.

### File thay đổi

- `tools/__init__.py`, `tools/ch_sync/` (mới):
  - `errors.py` — `SyncConfigError` (exit 2), `SyncDataError` (1), `SyncConflictError` (3).
  - `registry.py` + `registry.yaml` — ánh xạ cột/khóa/mode; validate với schema canonical của sink.
  - `manifest.py` — manifest JSON theo contract §3.
  - `filters.py` — lọc repo/khoảng tuần.
  - `parquet.py` — đọc partition Hive, lập kế hoạch theo tháng, map cột, checksum.
  - `runner.py` — điều phối sink, scope, batch_id, ledger, rebuild daily.
  - `cli.py`, `__main__.py` — CLI + exit code.
  - `README.md`, `examples/manifest.example.json`, `requirements.txt`.
- `tests/tools/test_ch_sync.py` (mới) — 18 unit test.
- Task Pack: `STATUS.md`; sửa ghi chú lỗi thời của ING-02 trong `STATUS.md`.

### CLI

```powershell
# Dry-run (không kết nối ClickHouse)
.\processing\.venv\Scripts\python.exe -m tools.ch_sync --dry-run `
  --dataset metrics --repo sqlite_sqlite `
  --from-week 2026-01-05 --to-week 2026-01-26 `
  --source-version 2026-12-02T23:30:00Z

# Ghi thật
.\processing\.venv\Scripts\python.exe -m tools.ch_sync `
  --dataset metrics --repo sqlite_sqlite `
  --from-week 2026-01-05 --to-week 2026-01-26 `
  --source-version 2026-12-02T23:30:00Z

# Từ manifest
.\processing\.venv\Scripts\python.exe -m tools.ch_sync --manifest data/batches/b1/manifest.json

# Rebuild daily_activity
.\processing\.venv\Scripts\python.exe -m tools.ch_sync --rebuild-daily-activity 2026-01
```

- Exit: `0` thành công/skip; `1` lỗi dữ liệu/IO/schema/ClickHouse; `2` CLI/manifest/
  registry; `3` `STALE_SOURCE`/`WRITER_BUSY`/`LEDGER_CONFLICT`.
- Tham số phụ (implementation detail, không đổi contract): `--root` (resolve path
  tương đối), `--registry` (registry thay thế), `--log-level`.

### Dataset / registry thực tế

| Dataset | Bảng | Path mặc định | Mode mặc định |
|---|---|---|---|
| `cleaned` | `file_changes` | `data/cleaned/file_changes` | `append_new` |
| `metrics` | `file_week_metrics` + `repo_week_entropy` | `data/metrics/...` | `replace_scope` |
| `risk` | `file_week_risk` | `data/metrics/file_week_risk` | `replace_scope` |

Registry v1 bổ sung so với snippet contract §4: khóa `datasets`, `path`,
`default_mode`, `date_column`; thêm entry `repo_week_entropy`, `file_week_risk`.
Lý do: cần đường dẫn/mode/khóa partition để tool chạy được; key/mode/cột vẫn
được validate với `storage.clickhouse.sink`.

### Ngữ nghĩa thực tế

- `repo`, `week_start` thường chỉ nằm trong partition Hive
  (`repo=.../week_start=...`); tool đọc path và gắn lại vào hàng. `week_start`
  của `repo_week_entropy` là cột trong file.
- Chia batch theo **tháng partition** để giới hạn bộ nhớ; mỗi tháng một batch
  con. `batch_id` = base manifest (nếu có) + tháng, hoặc `sha256(...)` từ
  source/source_version/schema_version/mode/scope/bảng/path/rows/checksum.
- `file_changes`: `append_new` (mặc định), `upsert_partition`, hoặc
  `replace_scope` **chỉ qua manifest** (vì thay toàn bộ tháng; CLI bị từ chối).
- Bảng tuần/entropy/risk: `replace_scope` với scope = đúng các cặp
  `(repo, week_start)` có trong batch, nên không chạm tuần/repo khác trong cùng
  partition tháng.
- Cột `required: true` thiếu → `SyncDataError` trước khi ghi; optional thiếu →
  `NULL` (không 0); `churn_type` mặc định `""`, `schema_version` mặc định `1`.
- Manifest `rows`/`checksum` (nếu có) được đối soát **trước** khi ghi.
- Checksum = sha256 của danh sách `(path POSIX tương đối, size)` — inventory
  checksum, không đọc nội dung Parquet.

### Acceptance criteria

| AC (task §14) | Kết quả | Bằng chứng |
|---|---|---|
| CLI `--dry-run` với Parquet hiện có | PASS | dry-run thật trên `data/metrics` + `data/cleaned`, exit 0 |
| Load `file_changes` từ `data/cleaned` vào CH | PASS (mock) / CH thật **NOT RUN** | unit: staging insert + anti-join + map cột; không có ClickHouse thật |
| Load `file_week`/`repo_week_entropy` | PASS (mock) / CH thật **NOT RUN** | unit: `replace_scope` + weeks scope; dry-run thật |
| Cùng manifest hai lần → skip/không nhân đôi | PASS | `test_second_run_skips_committed_batch` |
| Crash giả lập → rerun an toàn | **NOT RUN** cho tool | hành vi ledger/staging thuộc sink CH-01; `tests/storage` integration đã kiểm chứng crash-rerun |
| `source_version` cũ → `STALE_SOURCE` | PASS | `test_stale_source_maps_to_conflict` → exit 3; `--force` ghi được |
| Thiếu cột bắt buộc → fail | PASS | `test_missing_required_source_column_fails` |
| Cột optional thiếu → NULL | PASS | unit: `delete_ratio`/`entropy_contrib` = None |
| Dataset mới qua registry | PASS | registry khóa `datasets`; thêm `repo_week_entropy`/`file_week_risk`; test plan entropy |
| Không tính metric | PASS | không import `processing`; chỉ map/load |
| Test fixture + mock/container | PASS | 18 test fixture + fake client |

### Contract deviations / ghi nhận

- Contract `parquet-sync-contract.md` §4 snippet khai `added_lines`/`deleted_lines`
  là `Nullable(UInt64)`, trong khi `clickhouse-schema-contract.md` §3 và sink
  CH-01 yêu cầu `UInt64` non-null. Tool theo **schema contract + sink**: registry
  khai `UInt64` `required: true`; dữ liệu `data/cleaned` hiện có 0 NULL trên
  mẫu kiểm tra. Đây là mâu thuẫn tài liệu cần xử lý ở contract (không tự đổi sink).
- `replace_scope` cho `file_changes` bị giới hạn qua manifest; contract §2 vẫn
  liệt kê mode này cho bootstrap. Đây là guard an toàn, không đổi contract.
- `--rebuild-daily-activity` gọi `sink.rebuild_daily_activity(None, months)`
  vì sink CH-01 không dùng `handle` trong hàm này.

### Kiểm chứng đã chạy

- `pytest tests\tools\test_ch_sync.py -q` → **18 passed** (1.1s), gồm:
  registry/schema, plan partition + lọc tuần, đọc `week_start` từ cột (entropy),
  checksum ổn định, replace_scope
  metrics (weeks + `delete_ratio=NULL`), `file_changes` append + map
  `author_date → committed_at`, skip batch đã commit, stale → exit 3 + `--force`,
  thiếu cột bắt buộc, dataset rỗng, manifest thiếu `source_version`, rows/checksum
  lệch, dry-run không kết nối CH, CLI exit 0/2.
- `pytest tests\tools\test_ch_sync.py tests\storage\test_clickhouse_sink_unit.py -q`
  → **34 passed**.
- Dry-run dữ liệu thật:
  - `--dataset metrics --repo sqlite_sqlite --from-week 2026-01-05 --to-week 2026-01-19`
    → `file_week_metrics` 103 dòng/tháng 202601, `repo_week_entropy` 3 dòng;
  - `--dataset metrics ... --to-week 2026-01-26` → 139 + 4 dòng;
  - `--dataset metrics ... --to-week 2026-02-16` → 240 + 7 dòng, months
    `202601,202602`;
  - `--dataset cleaned --repo sqlite_sqlite --from-week 2026-01-05 --to-week 2026-01-19`
    → `file_changes` 371 dòng/tháng 202601, mode `append_new`;
  - Manifest hai bảng (rows + checksum thật, sqlite 2026-01-05..2026-01-26)
    `--dry-run` → exit 0, đối soát rows/checksum đúng; manifest lệch rows bị
    chặn với exit 1 trước khi ghi.
- `python -m tools.ch_sync --help` → exit 0 (console UTF-8).

### Chưa chạy

- Integration ClickHouse thật: Docker daemon không chạy trong môi trường hiện tại;
  chưa có test ghi thật cho SYNC-01. Sink CH-01 đã có integration test riêng
  (`tests/storage`, cần `CLICKHOUSE_INTEGRATION=1`).
- Chưa bootstrap toàn bộ 9 repo/13,6M dòng (chỉ dry-run có lọc repo/tuần).

### GAP / rủi ro còn lại

- `GAP-10` (`delete_ratio`) vẫn mở: loader ghi NULL nếu cột thiếu.
- Risk Parquet chưa tồn tại; path do ML-04 quyết định (`GAP-17` đã chốt store,
  chưa chốt cột/path output).
- Scope replace được suy từ dữ liệu có trong batch: nếu nguồn xóa hẳn một tuần,
  tuần đó không bị xóa khỏi ClickHouse. Cần rebuild/delete thủ công khi cần.
- Checksum là inventory checksum, không phải hash nội dung; thay đổi nội dung
  giữ nguyên tên+kích thước file sẽ không đổi checksum.

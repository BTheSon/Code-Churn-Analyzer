# ClickHouse schema và sink (CH-01)

Thư mục này chứa DDL canonical và sink idempotent dùng chung cho:

- direct writer (STR-01 / MET-01 / ML-04);
- tool ẩn Parquet -> ClickHouse (SYNC-01).

Contract nguồn:

- `docs/agent-tasks/data-pipeline/contracts/clickhouse-schema-contract.md`
- `docs/agent-tasks/data-pipeline/contracts/clickhouse-sink-contract.md`
- Quyết định: DEC-09..DEC-14, DEC-20.

## 1. Thành phần

| File | Nội dung |
|---|---|
| `init.sql` | 5 bảng phân tích + MV `daily_activity_mv` + `_sync_ledger` |
| `sink/` | Package `storage.clickhouse.sink` (không phụ thuộc processing/ingestion/api) |
| `test_dedupe.sql` | Kiểm chứng thủ công ReplacingMergeTree + MV (destructive) |

Bảng staging (`file_changes_staging`, ...) **không** khai báo trong `init.sql`.
`ClickHouseSink.ensure_schema()` tạo chúng bằng
`CREATE TABLE IF NOT EXISTS <staging> AS <target>` để luôn cùng cấu trúc,
engine, khóa và partition với bảng đích.

## 2. Sink API

```python
from storage.clickhouse.sink import ClickHouseSink, HttpClickHouseClient

client = HttpClickHouseClient.from_env()      # không cần thư viện ngoài
sink = ClickHouseSink(client)
sink.ensure_schema()                          # idempotent

handle = sink.begin_batch(
    batch_id="spark:q1:7",                    # deterministic
    source="spark_stream",                    # hoặc parquet_sync
    source_version="2026-12-09T00:00:00Z",
    scope={"months": ["202612"]},             # file_changes
    mode="upsert_partition",
    checksum="...",                           # tùy chọn
)
result = sink.load_file_changes(handle, rows)
sink.commit_batch(handle)
```

Với bảng tuần/risk/entropy:

```python
handle = sink.begin_batch(
    batch_id="sync:<manifest-sha>",
    source="parquet_sync",
    source_version="2026-12-09T00:00:00Z",
    scope={"weeks": [{"repo": "r1", "week_start": "2026-12-07"}]},
    mode="replace_scope",
    target_table="file_week_metrics",
)
sink.replace_table_scope(handle, "file_week_metrics", rows)
sink.commit_batch(handle)
```

Hàm:

- `begin_batch(...)` -> `BatchHandle` (có `skipped=True` nếu batch đã commit).
- `load_file_changes(handle, rows, rebuild_daily=True)` -> `LoadResult`.
- `replace_table_scope(handle, table, rows)` -> `LoadResult`.
- `rebuild_daily_activity(handle, months)` -> `LoadResult`.
- `commit_batch(handle)` / `fail_batch(handle, error)`.
- `ensure_schema()`.

`rows` nhận list dict, iterable dict, hoặc Spark DataFrame/Row
(`toLocalIterator`/`collect`). Sink chỉ project các cột thuộc bảng đích; cột
optional thiếu -> `NULL` (riêng `churn_type` -> chuỗi rỗng); cột bắt buộc
thiếu -> `VALIDATION_ERROR`.

## 3. Ba mode

| Mode | Bảng | Hành vi |
|---|---|---|
| `append_new` | `file_changes` | staging -> `LEFT ANTI JOIN` theo khóa -> insert; MV tự cộng |
| `upsert_partition` | `file_changes` | staging = target FINAL của tháng + batch; `REPLACE PARTITION`; rebuild `daily_activity` |
| `replace_scope` | `file_changes`, `file_week_metrics`, `file_week_risk`, `repo_week_entropy` | staging = batch + phần ngoài scope của tháng; `REPLACE PARTITION`; rebuild daily nếu là `file_changes` |

`replace_scope` yêu cầu batch là **snapshot đầy đủ của scope**; nếu chỉ là
delta, dữ liệu ngoài delta trong scope sẽ mất.

## 4. Ledger và idempotency

- `received` -> `staging` -> `committed` | `failed`.
- Cùng `batch_id` + `target_table`:
  - đã `committed` + checksum khớp -> `skipped`, không ghi;
  - đã `committed` + checksum khác -> `LEDGER_CONFLICT`.
- Cùng `scope_hash` còn batch khác `received/staging` -> `WRITER_BUSY`.
- `source_version` cũ hơn bản đã commit trên cùng scope -> `STALE_SOURCE`
  (trừ `force=True`; áp dụng cho `upsert_partition`/`replace_scope`).
- Lỗi trong lúc load -> ledger `failed` rồi re-raise lỗi gốc.

## 5. Đọc dữ liệu

- `file_changes`, `file_week_metrics`, `file_week_risk`, `repo_week_entropy`:
  đọc bằng `FINAL` (hoặc `argMax(updated_at)`) vì `ReplacingMergeTree`.
- `daily_activity`: `uniqExactMerge(commits)`, `sum(added)`, `sum(deleted)`.
- Sau `upsert_partition`/`replace_scope`, partition tháng có thể còn nhiều bản
  vật lý cùng khóa; `FINAL` chọn `updated_at` lớn nhất. `rebuild_daily_activity`
  cũng đọc `file_changes FINAL`, nên tổng không bị cộng lặp.

## 6. Áp dụng schema

ClickHouse 24.3, database mặc định `default`:

```bash
docker exec -i clickhouse clickhouse-client --multiquery < storage/clickhouse/init.sql
```

Hoặc để sink tự tạo:

```python
ClickHouseSink(HttpClickHouseClient.from_env()).ensure_schema()
```

Migration/recreate: DDL thay đổi kiểu cột so với bản cũ (xem contract §11).
Không tự chạy migration trên dữ liệu chia sẻ; nếu bảng cũ tồn tại với kiểu cũ,
cần recreate theo quy trình của người vận hành. Sink không tự `DROP`/`TRUNCATE`
bảng chính.

## 7. Kiểm thử

Unit test (không cần Docker):

```powershell
.\processing\.venv\Scripts\python.exe -m pytest tests\storage\test_clickhouse_sink_unit.py -q
```

Integration test (cần ClickHouse thật, dùng database riêng `ch_sink_it`):

```powershell
$env:CLICKHOUSE_INTEGRATION="1"
$env:CLICKHOUSE_HOST="localhost"
$env:CLICKHOUSE_HTTP_PORT="8123"
.\processing\.venv\Scripts\python.exe -m pytest tests\storage\test_clickhouse_sink_integration.py -q
```

## 8. Giới hạn đã biết

- Hành vi `REPLACE PARTITION` với MV `daily_activity` trên ClickHouse 24.3 chỉ
  được kiểm chứng khi chạy integration test/Stage 3 (DEC-13).
- GAP-23 (aggregate state `daily_activity`) được chấp nhận non-blocking bởi
  DEC-20: giữ `AggregateFunction(uniqExact, String)`.
- Sink không chứa công thức metric; `delete_ratio` đã chốt theo `DEC-22` (`sum(deleted_lines) / churn_abs`) và được tính bởi `MET-01`.

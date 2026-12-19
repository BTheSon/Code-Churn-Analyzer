# tools/ch_sync — Parquet → ClickHouse (SYNC-01)

Tool vận hành ẩn: đọc Parquet có sẵn (hoặc mới tạo) và nạp vào ClickHouse theo
schema canonical, dùng chung sink idempotent của CH-01.

- **Không** tính churn/entropy/risk.
- **Không** join `commits`, không gán `is_bugfix`.
- **Không** sửa Parquet nguồn, không gọi Kafka/Git.
- **Không** import `processing`/`ingestion`/`api`.
- Chỉ gọi `storage.clickhouse.sink`.

Contract nguồn:

- `docs/agent-tasks/data-pipeline/contracts/parquet-sync-contract.md`
- `docs/agent-tasks/data-pipeline/contracts/clickhouse-schema-contract.md`
- `docs/agent-tasks/data-pipeline/contracts/clickhouse-sink-contract.md`
- Quyết định: DEC-09..DEC-14, DEC-20.

## 1. Dataset hỗ trợ

| Dataset (`--dataset`) | Bảng đích | Đường dẫn mặc định | Mode mặc định |
|---|---|---|---|
| `cleaned` | `file_changes` | `data/cleaned/file_changes` | `append_new` |
| `metrics` | `file_week_metrics`, `repo_week_entropy` | `data/metrics/file_week`, `data/metrics/repo_week_entropy` | `replace_scope` |
| `risk` | `file_week_risk` | `data/metrics/file_week_risk` (do ML-04 quy định) | `replace_scope` |

Cũng có thể truyền trực tiếp tên bảng trong registry (`file_changes`,
`file_week_metrics`, `repo_week_entropy`, `file_week_risk`).

Ánh xạ cột nằm trong `registry.yaml` (version 1). `repo` và `week_start`
được đọc từ partition Hive trong đường dẫn Parquet
(`repo=<repo_id>/week_start=YYYY-MM-DD`) và gắn lại vào từng hàng.

## 2. CLI

```powershell
# Dry-run: chỉ validate + in kế hoạch (không kết nối ClickHouse)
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

# Rebuild daily_activity theo tháng
.\processing\.venv\Scripts\python.exe -m tools.ch_sync --rebuild-daily-activity 2026-01
```

| Tham số | Ý nghĩa |
|---|---|
| `--manifest PATH` | Manifest JSON của batch |
| `--dataset NAME` | `cleaned`/`metrics`/`risk` hoặc logical table trong registry |
| `--repo` | Lọc `repo_id` (lặp lại được) |
| `--from-week`, `--to-week` | Khoảng tuần, **phải là thứ Hai** |
| `--source-version` | Bắt buộc khi không có manifest (GAP-21) |
| `--mode` | Ghi đè mode của registry/manifest |
| `--force` | Cho phép ghi đè `source_version` cũ |
| `--dry-run` | Validate + in kế hoạch, không ghi |
| `--rebuild-daily-activity YYYY-MM` | Rebuild `daily_activity` (lặp lại được) |
| `--root` | Gốc repo để resolve path tương đối (mặc định `.`) |
| `--registry` | Registry YAML thay thế |

Exit code: `0` thành công/skip, `1` lỗi dữ liệu/IO/schema/ClickHouse,
`2` CLI/manifest/registry không hợp lệ, `3` `STALE_SOURCE`/`WRITER_BUSY`/
`LEDGER_CONFLICT`.

## 3. Manifest

Xem `examples/manifest.example.json`. Trường bắt buộc: `source` =
`parquet_sync`, `source_version`, `schema_version` = 1, `tables[]`.
`scope` lọc theo `repos` + khoảng tuần. `tables[].rows` và
`tables[].checksum` (nếu có) được đối soát trước khi ghi; lệch → fail.

`batch_id` trong manifest là **base** của batch: mỗi tháng partition là một
batch con `<base>:<YYYYMM>` để ledger có thể skip/rerun theo tháng. Nếu không
có `batch_id`, tool tự tính `sha256(...)` từ source, source_version,
schema_version, mode, scope, bảng, path, số dòng, checksum.

## 4. Ngữ nghĩa ghi

- Chia batch theo **tháng partition** để giới hạn bộ nhớ và cho phép rerun theo tháng.
- `file_changes`: mặc định `append_new` (anti-join, MV tự cập nhật
  `daily_activity`); `upsert_partition` merge lại cả tháng.
  `replace_scope` chỉ dùng qua manifest vì nó thay **toàn bộ tháng** — manifest
  phải là snapshot đầy đủ của tháng.
- `file_week_metrics`/`repo_week_entropy`/`file_week_risk`: `replace_scope`
  với scope = đúng các cặp `(repo, week_start)` có trong batch. Tuần không có
  trong batch không bị chạm tới.
- Cột `required: true` thiếu → fail, không ghi.
- Cột optional thiếu → `NULL` (không ghi 0). Riêng `churn_type` mặc định `""`,
  `schema_version` mặc định `1` theo registry.
- Cột lạ trong Parquet → bỏ qua và cảnh báo.
- `delete_ratio` đã chốt theo `DEC-22` (do `MET-01` tính); nếu Parquet cũ thiếu cột thì giữ `NULL`.

## 5. Checksum

`dataset_checksum` = `sha256` của danh sách `(đường dẫn POSIX tương đối, kích
thước file)` đã sắp xếp. Đây là **inventory checksum**, không đọc nội dung
Parquet, nên rẻ trên dataset hàng nghìn file. Cùng một cây file cho cùng
checksum; đổi tên/kích thước file sẽ đổi checksum. `--dry-run` in checksum để
dùng khi tạo manifest.

## 6. Kiểm thử

```powershell
.\processing\.venv\Scripts\python.exe -m pytest tests\tools\test_ch_sync.py -q
```

Test dùng Parquet fixture nhỏ + fake ClickHouse client (không cần Docker) và
không gọi mạng.

## 7. Giới hạn đã biết

- Scope `replace_scope` được suy ra từ dữ liệu **có trong batch**; nếu nguồn xóa
  hẳn một tuần, tuần đó không bị xóa khỏi ClickHouse (cần rebuild/delete thủ
  công). Đây là giới hạn của mode replace theo scope, không phải hành vi ẩn.
- Không kiểm chứng được "batch có đủ toàn bộ tháng" cho `file_changes`
  `replace_scope`; tool chỉ cảnh báo và yêu cầu dùng qua manifest.
- `repo_week_entropy` hiện gom nhiều tuần trong một file: plan đọc cột
  `week_start` một lần, sau đó file được đọc lại theo từng tháng.
- Chưa có integration test ClickHouse trong repo (cần container); sink đã có
  integration test riêng ở `tests/storage`.

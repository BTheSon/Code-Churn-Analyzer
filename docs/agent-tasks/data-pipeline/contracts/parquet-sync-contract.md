# Contract — Parquet Sync

## 1. Mục đích

Định nghĩa input/output của tool ẩn `tools/ch_sync`, dùng để đồng bộ Parquet có sẵn hoặc mới tạo vào ClickHouse cho PTTK.

Tool:

- Chỉ đọc Parquet + manifest/registry.
- Không tính metric, không join nghiệp vụ, không sửa nguồn.
- Gọi `storage.clickhouse.sink` để ghi.
- Không import `ingestion`, `processing`, `api`, `frontend`.

## 2. Nguồn Parquet

| Dataset | Đường dẫn hiện tại | Bảng đích | Khóa | Mode |
|---|---|---|---|---|
| Cleaned file changes | `data/cleaned/file_changes` | `file_changes` | `(repo, commit_hash, file_path)` | `replace_scope` theo tháng hoặc `append_new` |
| File week metrics | `data/metrics/file_week` | `file_week_metrics` | `(repo, week_start, file_path)` | `replace_scope` |
| Repo week entropy | `data/metrics/repo_week_entropy` | `repo_week_entropy` | `(repo, week_start)` | `replace_scope` |
| Risk output | `UNKNOWN — do ML-04 quy định` | `file_week_risk` | `(repo, week_start, file_path)` | `replace_scope` |
| Dataset mới | registry | registry | registry | registry |

- `repo` trong Parquet = `repo_id`.
- `author_date` trong cleaned Parquet map sang `committed_at`.
- `file_changes` cleaned có `loc_after`, `loc_confident`, `added_lines`, `deleted_lines`, `is_bugfix`.
- Metrics Parquet hiện có thêm cột nội bộ (`loc_after_week_end`, `loc_valid`, `last_commit_hash`, `entropy_raw`); loader bỏ qua nếu registry không map.

## 3. Manifest

Mỗi lần sync nên có manifest. Nếu không có, CLI phải yêu cầu `--source-version`.

```json
{
  "batch_id": "sha256:...",
  "source": "parquet_sync",
  "source_version": "2026-12-02T23:30:00Z",
  "schema_version": 1,
  "mode": "replace_scope",
  "scope": {
    "repos": ["sqlite_sqlite"],
    "week_start_from": "2026-01-05",
    "week_start_to": "2026-03-30"
  },
  "tables": [
    {
      "logical_table": "file_week_metrics",
      "format": "parquet",
      "path": "data/metrics/file_week",
      "rows": 12345,
      "checksum": "sha256:...",
      "columns": ["repo", "week_start", "file_path", "churn_abs", "churn_rel", "delete_ratio", "churn_count", "n_authors", "entropy_contrib", "updated_at"]
    }
  ]
}
```

| Trường | Bắt buộc | Quy tắc |
|---|---|---|
| `batch_id` | Có | Deterministic từ manifest (trừ chính nó) hoặc checksum nội dung |
| `source` | Có | `parquet_sync` |
| `source_version` | Có | Timestamp/version của dữ liệu nguồn; dùng so sánh mới/cũ |
| `schema_version` | Có | Phiên bản registry/manifest |
| `mode` | Có | `append_new`, `upsert_partition`, `replace_scope` |
| `scope` | Có với replace | Repo + khoảng tuần |
| `tables[]` | Có | Danh sách bảng cần sync |
| `tables[].path` | Có | Đường dẫn Parquet, tương đối từ repo root hoặc tuyệt đối |
| `tables[].rows` | Khuyến nghị | Dùng đối soát |
| `tables[].checksum` | Khuyến nghị | SHA-256 của file/thư mục |
| `tables[].columns` | Khuyến nghị | Cột có trong Parquet |

`batch_id` có thể tính:

```text
sha256(
  source + source_version + schema_version + mode +
  sorted(scope) + sorted(table, path, rows, checksum)
)
```

## 4. Registry

`tools/ch_sync/registry.yaml`:

```yaml
version: 1
tables:
  file_changes:
    target: file_changes
    key: [repo, commit_hash, file_path]
    modes: [append_new, upsert_partition, replace_scope]
    columns:
      repo: {type: String, required: true, source: repo}
      commit_hash: {type: String, required: true}
      file_path: {type: String, required: true}
      committed_at: {type: TimestampUTC, required: true, source: author_date}
      author_name: {type: String, required: true}
      author_email: {type: String, required: true}
      added_lines: {type: Nullable(UInt64), required: false}
      deleted_lines: {type: Nullable(UInt64), required: false}
      loc_after: {type: Nullable(Int64), required: false}
      is_bugfix: {type: Nullable(Bool), required: false}
      churn_type: {type: Nullable(String), required: false}
      schema_version: {type: UInt32, required: true, default: 1}
      updated_at: {type: TimestampUTC, required: true}

  file_week_metrics:
    target: file_week_metrics
    key: [repo, week_start, file_path]
    modes: [replace_scope]
    columns:
      repo: {type: String, required: true}
      week_start: {type: Date, required: true}
      file_path: {type: String, required: true}
      churn_abs: {type: Float64, required: true}
      churn_rel: {type: Nullable(Float64), required: false}
      delete_ratio: {type: Nullable(Float64), required: false}
      churn_count: {type: UInt32, required: true}
      n_authors: {type: UInt32, required: true}
      entropy_contrib: {type: Nullable(Float64), required: false}
      updated_at: {type: TimestampUTC, required: true}
```

Quy tắc:

- Cột `required: true` thiếu → fail batch.
- Cột `required: false` thiếu → ghi NULL (không ghi 0).
- Cột lạ trong Parquet → bỏ qua + cảnh báo.
- `source` cho phép đổi tên (`author_date` → `committed_at`).
- Registry thay đổi phải tăng `version` và ghi Handoff.

## 5. Mode

### 5.1. `append_new`

- Chỉ insert key chưa tồn tại.
- Dùng cho `file_changes` incremental.
- Không dùng cho bảng aggregate.

### 5.2. `upsert_partition`

- Dựng lại partition tháng trong staging:
  - existing rows của tháng + batch rows;
  - dedupe theo key, chọn `updated_at` mới nhất.
- `REPLACE PARTITION` sang bảng đích.
- Dùng khi Parquet chứa bản ghi sửa/đến muộn.

### 5.3. `replace_scope`

- Batch phải chứa **toàn bộ** dữ liệu của scope.
- Dựng lại partition tháng = phần ngoài scope + batch.
- `REPLACE PARTITION`.
- Dùng cho metrics/entropy/risk và bootstrap.

> Nếu batch chỉ chứa delta mà dùng `replace_scope`, dữ liệu ngoài delta sẽ bị mất. Tool phải validate `scope` + manifest; không tự đoán.

## 6. Source version và chống ghi đè cũ

- Trước khi replace, so `source_version` với batch committed gần nhất của cùng scope.
- Nếu `source_version` cũ hơn → fail `STALE_SOURCE`.
- `--force` cho phép ghi đè; phải log lý do.
- Nếu không có `source_version` và không có manifest → từ chối (GAP-21).

## 7. CLI

```powershell
# Từ thư mục gốc
python -m tools.ch_sync --manifest data/batches/<batch>/manifest.json

python -m tools.ch_sync --dataset metrics --repo sqlite_sqlite \
  --from-week 2026-01-05 --to-week 2026-03-30 \
  --source-version 2026-12-02T23:30:00Z

python -m tools.ch_sync --rebuild-daily-activity 2026-01

python -m tools.ch_sync --dry-run --manifest ...
```

| Tham số | Ý nghĩa |
|---|---|
| `--manifest PATH` | Manifest đầy đủ |
| `--dataset` | `cleaned`/`metrics`/`risk`/registry key |
| `--repo` | Lặp lại được |
| `--from-week`, `--to-week` | Scope tuần (thứ Hai) |
| `--source-version` | Bắt buộc nếu không có manifest |
| `--mode` | Ghi đè mode |
| `--force` | Cho phép ghi đè source cũ |
| `--dry-run` | Validate + in kế hoạch, không ghi |
| `--rebuild-daily-activity YYYY-MM` | Rebuild tháng |

Exit code gợi ý:

- `0`: thành công/skip do đã committed.
- `1`: lỗi dữ liệu/IO/schema.
- `2`: CLI/config/manifest không hợp lệ.
- `3`: `STALE_SOURCE` hoặc xung đột writer.

## 8. Không làm

- Không tính churn/entropy/risk.
- Không join `commits` để gán `is_bugfix`.
- Không sửa Parquet nguồn.
- Không gọi Kafka/Git.
- Không tự chọn giá trị cho cột thiếu.
- Không ghi khi manifest/registry không khớp.

## 9. Lỗi

| Lỗi | Hành vi |
|---|---|
| Manifest thiếu | Fail, in usage |
| `batch_id`/checksum sai | Fail, không ghi |
| Cột bắt buộc thiếu | Fail, ghi rõ cột/table |
| `source_version` cũ | Fail `STALE_SOURCE` |
| Scope không đủ cho replace | Fail, không ghi |
| ClickHouse lỗi giữa batch | Ledger `failed`; rerun an toàn |
| Batch đã committed | Skip, exit 0 |

## 10. Bàn giao

Task SYNC-01 phải ghi:

- Đường dẫn code `tools/ch_sync/`.
- Format manifest/registry thực tế.
- Dataset/columns hỗ trợ.
- Lệnh chạy + exit code.
- Cách tính `batch_id`/`source_version`.
- Test fixture đã dùng.
- GAP còn lại.

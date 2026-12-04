# Contract — Normalized File Change

## 1. Mục đích

Định nghĩa bản ghi cấp tệp **đã chuẩn hóa** sau ingestion, trước khi gửi Kafka. Đây là contract giữa:

- `ING-02` (producer của bản ghi chuẩn hóa).
- `KFK-01` (đóng gói event).
- `STR-01` (parse/validate).
- `SYNC-01` (đọc Parquet `data/cleaned/file_changes`).

Contract này **không** mô tả cách lưu Parquet; nó mô tả ý nghĩa, kiểu, khóa và bất biến.

## 2. Định danh

| Trường | Kiểu logic | Bắt buộc | Quy tắc |
|---|---|---|---|
| `repo_id` | String | Có | `owner_name` từ `clone_url`; `[A-Za-z0-9._-]+` |
| `commit_hash` | String | Có | Git full hash; không rỗng |
| `file_path` | String | Có | Path đích sau chuẩn hóa; không rỗng; dùng `/` |

Khóa logic: `(repo_id, commit_hash, file_path)`.

- `repo_id` **không** phải `owner/name`.
- `file_path` là path đích; với rename hiện tại (`--no-renames`) rename thành xóa + thêm.
- Không dùng `author_name` làm định danh.

## 3. Thời gian

| Trường | Kiểu logic | Bắt buộc | Quy tắc |
|---|---|---|---|
| `committed_at` | Timestamp UTC | Có | Author date từ `%aI`; chuẩn hóa UTC |
| `week_start` | Date | Có | Thứ Hai của tuần chứa `committed_at`, UTC |
| `updated_at` | Timestamp ms UTC | Có | Thời điểm bản ghi được tạo/cập nhật |

- `committed_at` là author date (DEC-06), không phải committer date.
- Tuần bắt đầu thứ Hai; không dùng timezone local.
- Khi một commit có nhiều file, tất cả dùng cùng `committed_at`.

## 4. Tác giả

| Trường | Kiểu logic | Bắt buộc | Quy tắc |
|---|---|---|---|
| `author_email` | String | Có (có thể rỗng) | Trim + lowercase; định danh tác giả |
| `author_name` | String | Có (có thể rỗng) | Trim; chỉ hiển thị |

- `n_authors`, `daily_activity` dùng `author_email`, không dùng `author_name`.
- Không hiển thị email trên UI (ngoài phạm vi Task Pack).

## 5. Số dòng và LOC

| Trường | Kiểu logic | Nullable | Quy tắc |
|---|---|---|---|
| `added_lines` | UInt64 | Có | NULL = binary; không thay bằng 0 |
| `deleted_lines` | UInt64 | Có | NULL = binary; không thay bằng 0 |
| `loc_after` | Int64 | Có | LOC sau commit; có thể âm nếu dữ liệu first-parent không nhất quán |
| `loc_confident` | Boolean | Có | `false` khi commit thuộc root thiếu first-parent |

- Binary bị **loại** khỏi normalized feed; nếu còn, NULL giữ nguyên.
- `loc_after` tính trên **raw trước khi lọc** để không đứt chuỗi first-parent.
- Thứ tự tính LOC: first-parent chain theo Git, không theo thứ tự Kafka.
- `loc_after < 0` không bị xóa; ghi cảnh báo/metadata.
- Quy tắc `churn_rel` khi `loc_after = 0` thuộc GAP-11; contract này không chốt.

## 6. Nhãn và phân loại

| Trường | Kiểu logic | Nullable | Quy tắc |
|---|---|---|---|
| `is_bugfix` | Boolean | Có | NULL = chưa phân loại; không mặc định false |
| `churn_type` | String | Có | Dự phòng; hiện NULL/chuỗi rỗng |
| `schema_version` | UInt32 | Không | Phiên bản schema; hiện `1` |

- `is_bugfix` là nhãn proxy, không phải ground truth.
- Việc label được điền bởi ML-01/transport (GAP-06); normalized feed có thể NULL.
- `churn_type` không dùng trong phạm vi hiện tại.

## 7. Chuẩn hóa và làm sạch

Trước khi phát normalized feed:

1. Chuẩn hóa `file_path`: trim, bỏ `./`, gộp `//`.
2. Lowercase/trim `author_email`; trim `author_name`.
3. Loại binary (`added_lines`/`deleted_lines` NULL).
4. Loại thay đổi 0 dòng (`0/0`) — chmod/empty diff.
5. Loại merge commit khỏi `file_changes` (sau khi LOC đã tính).
6. Loại path theo `config/cleaning_rules.yaml`: ignored dirs, lockfile, generated suffix, binary extension.
7. Loại bot theo `bot_substrings`.
8. Loại `committed_at` ngoài `date_bounds` (mặc định >= 1990-01-01, không tương lai).
9. Deduplicate theo khóa logic.

**Chưa chốt / chưa implement:**

- **GAP-19**: thay đổi chỉ whitespace. `--numstat` không đủ; cần diff/patch hoặc Git option. Chưa chọn.
- **GAP-19**: gộp rename về một path. Hiện `--no-renames` tạo xóa + thêm; chưa có mapping path cũ → mới.
- Nếu chưa chốt, task phải ghi `UNRESOLVED`, không tuyên bố FR-04 hoàn tất.

## 8. Thứ tự và tính tất định

- Trong một repo, bản ghi phải giữ thứ tự first-parent/commit order khi tính LOC.
- Khi phát Kafka, thứ tự event không được dùng để tính LOC.
- Với cùng input và config, normalized feed phải tất định (trừ `updated_at`).
- Không phụ thuộc thứ tự file trong filesystem.

## 9. Quan hệ với Parquet `data/cleaned`

Contract logic tương đương dataset `data/cleaned/file_changes` hiện tại:

- Cột tối thiểu: `repo`, `commit_hash`, `file_path`, `author_date`, `author_email`, `author_name`, `added_lines`, `deleted_lines`, `loc_after`, `week_start`.
- `repo` trong Parquet = `repo_id`.
- `author_date` trong Parquet tương ứng `committed_at`.
- Khi sync Parquet, tool phải map `author_date` → `committed_at`; không đổi giá trị.

## 10. Bất biến kiểm tra

- Không có `(repo_id, commit_hash, file_path)` trùng sau normalize/dedupe.
- `week_start` là thứ Hai.
- `committed_at` nằm trong `[week_start, week_start + 7 ngày)`.
- `file_path` không rỗng, không chứa `\`.
- `added_lines`/`deleted_lines` NULL hoặc >= 0; không có một NULL một số.
- `loc_after` NULL hoặc Int64 (có thể âm).
- `schema_version` hiện `1`.

## 11. Ví dụ

```json
{
  "repo_id": "sqlite_sqlite",
  "commit_hash": "0f1a2b3c...",
  "file_path": "src/vdbe.c",
  "committed_at": "2026-01-06T10:15:00Z",
  "week_start": "2026-01-05",
  "author_name": "Alice",
  "author_email": "alice@example.com",
  "added_lines": 12,
  "deleted_lines": 3,
  "loc_after": 4210,
  "loc_confident": true,
  "is_bugfix": null,
  "churn_type": null,
  "schema_version": 1,
  "updated_at": "2026-01-06T10:16:00.123Z"
}
```

## 12. Commit record đi kèm

Bản ghi file-change đi kèm bản ghi commit đã chuẩn hóa; xem `normalized-commit-contract.md`. `KFK-01` phát `commit` event trước `file_change` cùng `commit_hash`.

## 13. Thay đổi contract

- Thêm trường: compatible nếu optional.
- Đổi nghĩa/kiểu/khóa: breaking; phải tăng `schema_version`, cập nhật contract, task và consumer.
- Không đổi `repo_id`/`committed_at` nếu chưa có quyết định mới.

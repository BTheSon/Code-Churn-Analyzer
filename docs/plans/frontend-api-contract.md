# Hợp đồng API đọc dữ liệu — Frontend (CONFIRMED)

> **Trạng thái: CONFIRMED (2026-12-18).** Tài liệu này là hợp đồng đọc dữ liệu
> đã chốt cho dashboard và Backend API (`api/`). Các endpoint `/entropy`,
> `/risk-ranking`, `/health` bám theo SRS; `/repositories`, `/churn-weekly`,
> `/commits-weekly`, `/authors` bổ sung theo FR-12.
>
> Nguồn dữ liệu tham chiếu: `storage/clickhouse/init.sql`,
> `docs/agent-tasks/data-pipeline/contracts/clickhouse-schema-contract.md`.
> UI hiện dùng mock qua adapter; khi chạy với API thật chỉ cần bật `VITE_DATA_SOURCE=api`.

## 1. Quy ước chung

| Quy ước | Giá trị |
| --- | --- |
| Định dạng | JSON, field `snake_case` |
| Thời gian | ISO 8601 UTC; `week_start` là thứ Hai, dạng `YYYY-MM-DD` |
| Repository | `repo_id = owner_name` (DEC-05), không dùng `owner/name` |
| Tỷ lệ | `churn_rel`, `entropy_norm` trong [0,1]; `1.0 = 100%` |
| NULL | Giữ `null`; không thay bằng 0 |
| Email | Không trả `author_email` cho UI; chỉ trả `author_name` |
| Sắp xếp | Entropy/churn/commit tăng dần theo tuần; risk giảm dần theo điểm |

Lỗi: HTTP 4xx/5xx kèm body `{ "detail": "..." }` (theo FastAPI). UI hiển thị lỗi và cho thử lại.

## 2. GET /repositories

Danh sách repository đang theo dõi. Nguồn đã chốt (`API-05`): hợp nhất dữ liệu từ
ClickHouse và `config/repos.yaml` — ưu tiên các repo thực sự có dữ liệu trong
ClickHouse (sắp xếp theo `repo_id` tăng dần, kèm `earliest_week`, `latest_week`
và ghép metadata `display_name`, `clone_url`, `description`, `enabled` từ
`config/repos.yaml`); các repo có trong `config/repos.yaml` nhưng chưa nạp vào
ClickHouse xuất hiện ở cuối danh sách với `earliest_week: null`, `latest_week: null`.

```json
[
  {
    "repo_id": "torvalds_linux",
    "display_name": "linux",
    "clone_url": "https://github.com/torvalds/linux.git",
    "description": "Linux kernel - operating system kernel",
    "enabled": true,
    "earliest_week": "2011-07-25",
    "latest_week": "2026-11-16"
  }
]
```

`display_name`, `clone_url`, `description` chỉ để hiển thị; `repo_id` là định danh.

## 3. GET /entropy

Tham số: `repo` (bắt buộc), `from`, `to` (tuần, tùy chọn).

```json
[
  {
    "repo": "kubernetes_kubernetes",
    "week_start": "2026-11-16",
    "n_files": 1240,
    "total_churn": 483212,
    "entropy_raw": 9.12,
    "entropy_norm": 0.87
  }
]
```

- `n_files = 0`: `entropy_raw = null`, `entropy_norm = null`.
- `n_files = 1`: `entropy_norm = 0`.
- `n_files > 1`: `entropy_norm = H / log2(n_files)`.
- Nguồn: `repo_week_entropy`.

## 4. GET /risk-ranking

Tham số: `repo`, `week`, `limit` (mặc định 100).

```json
[
  {
    "repo": "torvalds_linux",
    "week_start": "2026-11-16",
    "file_path": "tools/perf/util/evsel.c",
    "risk_score": 0.95,
    "churn_rel": 0.05,
    "churn_abs": 868,
    "churn_count": 2,
    "n_authors": 1,
    "entropy_contrib": 0.402,
    "model_version": "risk-2026-11-16-001"
  }
]
```

- Nguồn: join `file_week_risk` + `file_week_metrics` theo `(repo, week_start, file_path)`.
- Sắp xếp giảm dần theo `risk_score`; tie-break theo `file_path`.
- `churn_abs`, `churn_count`, `entropy_contrib`, `model_version` là **bổ sung PROPOSED**
  so với cột tối thiểu trong UC-01; nếu chưa có, UI vẫn hoạt động và hiển thị `—`.
- `risk_score` 0–1, không phải xác suất đã hiệu chuẩn.

## 5. GET /churn-weekly

Tham số: `repo`, `from`, `to`.

```json
[
  { "week_start": "2026-11-16", "added": 3200, "deleted": 1450, "churn_abs": 4650 }
]
```

- Nguồn đề xuất: `daily_activity`, cộng `sum(added)`, `sum(deleted)` theo tuần
  (`toMonday(day)`).
- Bất biến: `churn_abs = added + deleted`.
- `file_week_metrics` chỉ có `churn_abs`, nên không dùng bảng này để tách added/deleted.

## 6. GET /commits-weekly

Tham số: `repo`, `from`, `to`.

```json
[
  { "week_start": "2026-11-16", "commits": 1650, "bugfix_commits": 180 }
]
```

- `commits`: tổng commit duy nhất trong tuần (từ `daily_activity`, `uniqExactMerge`).
- `bugfix_commits`: số commit có `is_bugfix = 1`; có thể `null` nếu chưa phân loại.
- `is_bugfix` là nhãn proxy, không phải ground truth.

## 7. GET /authors

Tham số: `repo`, `from`, `to`, `limit` (mặc định 8).

```json
[
  {
    "author_id": "author-1x2y3z",
    "author_name": "Linus Torvalds",
    "commits": 3120,
    "added": 145000,
    "deleted": 62000
  }
]
```

- `author_id` là định danh opaque; không trả email.
- Tổng hợp theo `author_email` trong khoảng tuần, sắp xếp giảm dần theo `commits`.

## 8. GET /health

Đã triển khai trong `api/app/main.py`; frontend đọc:

```json
{
  "status": "ok",
  "service": "github-analyst-api",
  "version": "0.1.0",
  "checked_at": "2026-12-07T10:00:00Z",
  "pipeline": {
    "status": "healthy",
    "last_updated": "2026-12-07T09:55:00Z",
    "stale_after_minutes": 30,
    "record_counts": {
      "file_changes": 1,
      "file_week_metrics": 2,
      "file_week_risk": 3,
      "repo_week_entropy": 4,
      "daily_activity": 5,
      "total": 15
    }
  },
  "dependencies": [{ "name": "clickhouse", "status": "ok" }]
}
```

## 9. Điểm cần chốt

| Mã | Nội dung | Trạng thái |
| --- | --- | --- |
| API-01 | Tên/field chính xác của 4 endpoint bổ sung | CONFIRMED (2026-12-18) — giữ đúng contract mục 2, 5, 6, 7 |
| API-02 | Có bọc response trong `{ items, meta }` không | CONFIRMED (2026-12-18) — trả JSON array trực tiếp |
| API-03 | `/risk-ranking` trả thêm 4 cột hay UI tự join ở endpoint khác | CONFIRMED (2026-12-18) — join `file_week_risk FINAL` + `file_week_metrics FINAL`, trả đủ 4 cột bổ sung |
| API-04 | Phân trang server-side cho risk ranking | DEFERRED (chưa cần ở phạm vi hiện tại) |
| API-05 | Repository list lấy từ config hay DISTINCT ClickHouse | CONFIRMED (2026-12-18) — hợp nhất ClickHouse (xếp trước) + `config/repos.yaml` (chưa nạp xếp cuối) |

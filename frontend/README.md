# Frontend — Code Churn Analyzer

Dashboard React + TypeScript hiển thị hoạt động và biến động mã nguồn theo tuần:
Entropy, Code Churn, hoạt động commit, top tác giả và bảng xếp hạng rủi ro tệp.

## Stack

- React 19 + TypeScript + Vite
- Tailwind CSS v4 + shadcn/ui (Radix)
- Recharts (qua `Chart` của shadcn)
- TanStack Query (fetch/polling), React Router
- Vitest + Testing Library

## Lệnh

```bash
npm install
npm run dev      # http://localhost:5173
npm run test     # unit test
npm run build    # tsc + vite build
npm run preview
```

## Kiến trúc MVVM

```text
pages/view → features/*/model (ViewModel) → domain (models, ports)
                              └→ data port ← data/mock | data/http
```

- `src/domain`: model và `DashboardDataSource` (TypeScript thuần).
- `src/data`: DTO snake_case, mapper null-safe, adapter mock/HTTP, provider chọn nguồn.
- `src/features/*/model`: hook + selector thuần, không JSX.
- `src/features/*/view`, `src/pages`: chỉ render props/ViewModel.
- `src/shared`: UI dùng chung, format, tuần.

Quy ước: view không `fetch`, không import fixture; đổi `VITE_DATA_SOURCE=api` không sửa UI.

## Nguồn dữ liệu

`VITE_DATA_SOURCE=mock` (mặc định) dùng dataset sinh deterministic trong `src/data/mock`:
5 repository thật, 26 tuần gần nhất, churn/commit/entropy/risk nhất quán, có tuần
`nFiles=0`/`nFiles=1` và `churn_rel=null`.

Kịch bản mock: `VITE_MOCK_SCENARIO=normal|empty|error|stale`.

`VITE_DATA_SOURCE=api` gọi FastAPI qua `VITE_API_BASE_URL` (mặc định `/api`).
Dev đã cấu hình proxy `/api → http://localhost:8000`.

### Endpoint

| Endpoint | Trạng thái |
| --- | --- |
| `GET /health` | đã có |
| `GET /entropy` | đã đặc tả |
| `GET /risk-ranking` | đã đặc tả |
| `GET /repositories` | đã triển khai |
| `GET /churn-weekly` | đã triển khai |
| `GET /commits-weekly` | đã triển khai |
| `GET /authors` | đã triển khai |

Các endpoint bổ sung đều chỉ đọc; `/churn-weekly` và `/commits-weekly` suy ra từ
`daily_activity`; `/risk-ranking` trả thêm `churn_abs`, `churn_count`,
`entropy_contrib`, `model_version` (mapper chịu được thiếu trường).

## Bất biến hiển thị

- `repo_id` theo DEC-05 (`owner_name`), không đổi sang `owner/name`.
- Tuần bắt đầu thứ Hai, UTC; hiển thị `dd/MM/yyyy`.
- `churn_rel`, `entropy_norm`, `entropy_contrib`, `delete_ratio` NULL hiển thị `—`,
  không thay bằng 0; entropy NULL tạo khoảng trống trên biểu đồ.
- Không hiển thị `author_email`; chỉ hiển thị tên tác giả.
- `risk_score` là điểm 0–1, không phải xác suất đã hiệu chuẩn.
- "Cập nhật lần cuối" chỉ lấy từ `GET /health`.
- is_bugfix là nhãn proxy, không phải ground truth.

## Cấu trúc

```text
src/
├── app/            # providers, router, AppShell
├── pages/          # DashboardPage, PipelinePage
├── features/       # dashboard, entropy, churn, commits, risk, pipeline
├── domain/         # models + DashboardDataSource
├── data/           # DTO, mappers, mock, http, provider
├── shared/         # UI phụ trợ, format, tuần
└── components/ui/  # shadcn components
```

Tài liệu thiết kế tổng thể và kiểm thử: `docs/Phan_tich_thiet_ke_he_thong.md`.

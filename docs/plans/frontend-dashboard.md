# Plan — Giao diện Dashboard Code Churn Analyzer

> Trạng thái: **APPROVED** (2026-12-07). Đọc lại file này sau mỗi lần compact context trước khi tiếp tục công việc frontend.
> Phạm vi: chỉ thư mục `frontend/`. Không sửa `api/`, `processing/`, `storage/`, không chạy migration.

## 0. Quyết định đã chốt

| Hạng mục | Quyết định |
|---|---|
| Số trang | 2 trang: `/` (dashboard theo wireframe) và `/pipeline` (giám sát pipeline). Chi tiết tệp dùng drawer |
| Thành phần thêm | KPI cards + drawer chi tiết tệp. Không làm dark mode |
| API | Bổ sung 4 endpoint đọc PROPOSED: `/repositories`, `/churn-weekly`, `/commits-weekly`, `/authors` |
| Thư viện nền | TanStack Query + React Router + Vitest |
| Stack | React 19 + TypeScript + Tailwind CSS v4 + shadcn/ui + Recharts (qua shadcn chart) |
| Dữ liệu | Mock hoàn toàn qua adapter; API thật thay thế không đổi UI/ViewModel |

## 1. Căn cứ

- SRS `docs/Phan_tich_thiet_ke_he_thong.md` §2.6, Hình 2.6, Bảng 2.13; FR-07/08/09/12/13/14/15; UC-01..05, UC-09; TC-09.
- `storage/clickhouse/init.sql`, `contracts/clickhouse-schema-contract.md`, `contracts/metrics-contract.md`.
- `docs/image.png`: header navy, filter bar, lưới 2×2, bảng full-width.
- Dữ liệu report thực tế: 9 repo, tuần `2013-04-08` → `2026-11-16`, entropy ~0.06–0.99, repo id dạng `torvalds_linux`.
- Repo config: `config/repos.yaml` (10 repo).

### Điểm lệch và cách xử lý

| Vấn đề | Cách xử lý |
|---|---|
| `file_week_metrics` không có added/deleted theo tuần | Chart churn lấy từ `daily_activity` → tuần; mock đảm bảo `churn_abs = added + deleted` |
| Risk table cần `week` | Thêm chọn tuần xem rủi ro, mặc định tuần mới nhất trong range |
| `GET /repositories` chưa có | Endpoint PROPOSED; mock lấy từ `config/repos.yaml` |
| DDD ghi `repo = owner/name` vs DEC-05 `repo_id = owner_name` | UI hiển thị repoId là định danh, kèm displayName/cloneUrl; không đổi dữ liệu |
| `churn_rel`, `entropy_norm`, `entropy_contrib`, `delete_ratio` nullable | Hiển thị `—`, không thay 0; entropy null tạo gap |
| `risk_score` không phải xác suất hiệu chuẩn | Nhãn "Điểm rủi ro (0–1)" |
| `is_bugfix` là nhãn proxy | Không đưa lên KPI chính |
| Email tác giả không hiển thị | Domain dùng `authorId` opaque + `authorName` |
| "Cập nhật lần cuối" | Chỉ lấy từ `/health` |

## 2. Trang và chức năng

### `/` — Dashboard

Bố cục: Header navy (title, pipeline badge, last updated, refresh) → FilterBar (Repository, Từ tuần, Đến tuần, preset 4/12/26/52, Tuần xem rủi ro) → 4 KPI cards → lưới 2×2 (Entropy line, Churn stacked bar, Commit weekly, Top authors horizontal bar) → bảng xếp hạng rủi ro → drawer chi tiết.

Chức năng:
- Lọc repo + khoảng tuần, áp dụng ngay, đồng bộ URL `?repo=&from=&to=&week=`.
- Clamp from ≤ to; risk week nằm trong range; đổi repo reset tuần.
- Auto refresh dashboard 5 phút, health 60 giây, nút refresh thủ công.
- Loading skeleton, empty, error + thử lại, stale badge.
- Bảng rủi ro sort risk desc, sort cột, search path, phân trang 10/25/50; click mở drawer.
- KPI: tổng commit, tổng churn, entropy TB (bỏ null), số tệp risk ≥ 0.7 (ngưỡng UI).
- Drawer: path, repo, tuần, risk + mức, churn_abs, churn_rel %, churn_count, n_authors, entropy_contrib, model_version, ghi chú null.

### `/pipeline`

- Nguồn `GET /health`: trạng thái ok/degraded, pipeline healthy/stale/no_data/unknown, checked_at, last_updated + "x phút trước", stale_after_minutes.
- Bảng record counts 5 bảng + tổng.
- Dependency clickhouse + detail lỗi; nút refresh, auto 60s; banner API chỉ đọc.

### Ngoài phạm vi
- Không cấu hình repo, không chạy ingestion/training, không WebSocket, không auth, không ghi dữ liệu.

## 3. MVVM

```text
view → viewmodel (hooks + selectors) → domain
              └→ data port ← data/mock | data/http
```

- View chỉ render props/VM, không fetch, không import fixture, không tính nghiệp vụ.
- ViewModel: hook React + hàm thuần, quản lý filter/query, compose dữ liệu hiển thị, loading/error/empty. Không JSX.
- Domain: TypeScript thuần, không React.
- Data: mock và HTTP cùng implement `DashboardDataSource`.

### Cây thư mục

```text
src/
├── app/{App.tsx,providers.tsx,layout/AppShell.tsx}
├── pages/{dashboard/DashboardPage.tsx,pipeline/PipelinePage.tsx}
├── features/
│   ├── dashboard/model/{useDashboardFilters,useDashboardViewModel,filterLogic,selectors,queries}.ts
│   ├── dashboard/view/{DashboardView,FilterBar,KpiCards,DashboardState}.tsx
│   ├── entropy/view/EntropyChart.tsx
│   ├── churn/view/ChurnChart.tsx
│   ├── commits/view/{CommitActivityChart,TopAuthorsChart}.tsx
│   ├── risk/model/useRiskRanking.ts
│   ├── risk/view/{RiskTable,RiskDetailSheet,RiskScoreBadge}.tsx
│   └── pipeline/{model,view}
├── domain/models/*.ts
├── domain/ports/DashboardDataSource.ts
├── data/{dto,mappers,http,mock,provider.tsx}
├── shared/{ui,charts,components,lib}
└── test/setup.ts
```

## 4. Hợp đồng dữ liệu

### Domain
- `Repository { repoId, displayName, cloneUrl, description?, enabled, earliestWeek, latestWeek }`
- `WeeklyEntropy { repoId, weekStart, nFiles, totalChurn, entropyRaw: number|null, entropyNorm: number|null }`
- `WeeklyChurn { weekStart, added, deleted, churnAbs }`
- `WeeklyCommits { weekStart, commits, bugfixCommits: number|null }`
- `AuthorActivity { authorId, authorName, commits, added, deleted }`
- `FileRisk { repoId, weekStart, filePath, riskScore, churnRel: number|null, churnAbs, churnCount, nAuthors, entropyContrib: number|null, modelVersion }`
- `PipelineHealth` mirror `/health`.

### Endpoint
| Endpoint | Trạng thái | Tham số |
|---|---|---|
| `GET /health` | có | — |
| `GET /entropy` | đã đặc tả | repo, from, to |
| `GET /risk-ranking` | đã đặc tả | repo, week, limit |
| `GET /repositories` | PROPOSED | — |
| `GET /churn-weekly` | PROPOSED | repo, from, to |
| `GET /commits-weekly` | PROPOSED | repo, from, to |
| `GET /authors` | PROPOSED | repo, from, to, limit |

- DTO snake_case; mapper → camelCase, null-safe.
- `/risk-ranking` PROPOSED trả thêm `churn_abs`, `churn_count`, `entropy_contrib`, `model_version`.

### Mock
- Generator deterministic (seed cố định), repo thật: `torvalds_linux`, `kubernetes_kubernetes`, `mozilla-firefox_firefox`, `microsoft_vscode`, `sqlite_sqlite`.
- 26 tuần kết thúc `2026-11-16`; path thật theo repo; 6–12 tác giả.
- Sinh churn cấp file/tuần → aggregate churn, commits, authors; entropy tính thật; risk từ feature + nhiễu.
- Edge case: tuần n=0 (entropy null), n=1 (entropy 0), churnRel null, path dài, churn đột biến.
- Scenario `normal|empty|error|stale` qua `VITE_MOCK_SCENARIO`; latency 250–600ms.
- Env: `VITE_DATA_SOURCE=mock|api`, `VITE_API_BASE_URL=/api`, `VITE_MOCK_SCENARIO`, `VITE_MOCK_LATENCY_MS`.

## 5. UI

- Theme shadcn/Tailwind v4; header `#1f2d3d`; nền `#f5f7fa`; card trắng; chart colors: added #2563eb, deleted #dc2626, entropy #7c3aed, commits #0f766e, authors #d97706. Không chỉ dựa màu.
- `max-w-[1440px]`; responsive 1 cột < lg; bảng scroll ngang.
- Số `Intl.NumberFormat('vi-VN')`, trục compact, tooltip đầy đủ; tuần "Tuần dd/MM/yyyy".
- Header: badge pipeline + last updated + refresh.
- Filter: combobox repo/tuần, preset, reset, chọn tuần rủi ro.
- KPI: 4 thẻ + tooltip định nghĩa.
- Chart: Entropy 0–1 line (null gap, mean line); Churn stacked added/deleted; commits bar (bugfix overlay nếu có); top 8 authors horizontal bar; tooltip + empty + skeleton cùng chiều cao.
- Risk table: rank, path mono, risk score 3 số + mini bar, churn_rel %, n_authors, optional churn_abs/churn_count; badge ≥0.8 Cao, 0.6–0.8 TB, <0.6 Thấp (quy ước UI).
- Drawer: shadcn Sheet, ESC/focus trap.
- Pipeline: status card, counts table, dependency card.
- Empty/error cục bộ từng vùng; null = `—`, không hiển thị 0 giả.

## 6. Setup

```bash
cd frontend
npm i recharts lucide-react clsx tailwind-merge class-variance-authority @tanstack/react-query react-router-dom
npm i -D tailwindcss @tailwindcss/vite tw-animate-css @types/node vitest jsdom @testing-library/react @testing-library/user-event @testing-library/jest-dom
npx shadcn@latest init
npx shadcn@latest add chart button card select table badge skeleton sheet separator tooltip input alert command popover
```

- tsconfig: `baseUrl`, `paths @/*`.
- vite: tailwind plugin, alias, proxy `/api → localhost:8000` (rewrite prefix), vitest config.
- index.css: `@import "tailwindcss"` + tokens shadcn; bỏ CSS scaffold cũ.
- scripts: `test`, `test:watch`.

## 7. Lộ trình

| Phase | Nội dung | Trạng thái |
|---|---|---|
| 0 | Setup deps, Tailwind, shadcn, alias, proxy, Vitest | ✅ 2026-12-07 |
| 1 | Domain + mock generator + mapper + HTTP adapter | ✅ 2026-12-07 |
| 2 | AppShell, router, theme, ChartCard, format lib | ✅ 2026-12-07 |
| 3 | Dashboard: filter, KPI, 4 chart, risk table + drawer | ✅ 2026-12-07 |
| 4 | Pipeline page | ✅ 2026-12-07 |
| 5 | Responsive, a11y, test, build | ✅ 2026-12-07 |

### Ghi chú triển khai

- shadcn dùng base `radix`, preset `nova`; font Inter Variable (hỗ trợ tiếng Việt); không bật dark mode.
- Mock generator dùng seed cố định, 5 repo, 26 tuần `2026-05-25` → `2026-11-16`; có tuần `nFiles=1` (entropy 0), `nFiles=0` (null) và `churn_rel=null`.
- TanStack Query dùng `keepPreviousData` khi đổi bộ lọc; dashboard refetch 5 phút qua nút/invalidation, health polling 60 giây.
- Bổ sung kiểm tra: 19 unit test (selector, mapper, filter, mock invariants, KPI component) và `npm run build` pass.
- Cảnh báo build: bundle ~920 kB (Recharts) vượt ngưỡng 500 kB; chưa code-split vì phạm vi demo, ghi nhận để tối ưu sau.
- Đã kiểm tra trực quan 4 kịch bản mock: normal, empty, error, stale; responsive ở ~940 px không tràn ngang.
- File hướng dẫn chạy: `frontend/README.md`; biến môi trường mẫu: `frontend/.env.example`.
- Hợp đồng API chi tiết: `docs/plans/frontend-api-contract.md` (PROPOSED, chờ chốt).

## 8. Kiểm thử

- Selectors: KPI (range rỗng, all-null entropy, threshold), entropy n=0/1/>1, churn sum, top authors, rank tie-break.
- Format: percent, số lớn, tuần, null.
- Mapper: nullable, thiếu field optional.
- Filter logic: default 12 tuần, clamp, risk week.
- Mock dataset: deterministic, `churnAbs = added + deleted`, entropy khớp phân bố.
- Component smoke: KPI hoặc RiskTable render.
- `npm run test`, `npm run build`.

## 9. Điểm mở

| Mã | Nội dung | Trạng thái |
|---|---|---|
| API-01 | Schema response 4 endpoint PROPOSED | đã chấp thuận hướng, chốt field khi viết docs API |
| API-02 | `/risk-ranking` trả thêm 4 cột | PROPOSED, mapper chịu thiếu |
| DATA-01 | repo owner_name vs owner/name | UNRESOLVED, UI không đổi repoId |
| DATA-02 | Ngưỡng 0.7 "rủi ro cao" | quy ước UI |
| DATA-03 | Churn added/deleted từ daily_activity | nếu trống → empty, không suy diễn |
| DEPLOY | SPA fallback + proxy production | ngoài phạm vi |

## 10. Checklist nghiệm thu

> Trạng thái 2026-12-07: tất cả mục dưới đã được kiểm tra bằng `npm run test`, `npm run build` và trình duyệt (4 kịch bản mock).

- [x] Tailwind v4 + shadcn + Recharts; `npm run build` pass.
- [x] 2 route, layout theo wireframe; đã kiểm tra ~940 px, mobile dùng breakpoint Tailwind (chưa chụp riêng).
- [x] Filter repo/from/to/week đồng bộ URL, cập nhật mọi vùng.
- [x] 4 chart + KPI + bảng + drawer, số liệu nhất quán.
- [x] Empty/loading/error/stale; null `—`, entropy null gap.
- [x] Không email; risk không gọi xác suất; last updated từ /health.
- [x] View không fetch/import mock; đổi `VITE_DATA_SOURCE=api` không sửa UI.
- [x] Unit test selector/mapper/filter; build pass.
- [x] Không sửa api/processing/storage; không commit dist.

# Báo cáo kiểm chứng: biến động số dòng dữ liệu sau lần cào lại

- **Ngày:** 29/11/2026
- **Tác vụ:** Kiểm chứng bảng thống kê `commits` / `file_changes` (thô → sạch) và giải thích chênh lệch
- **Phạm vi:** `data/parquet` (10 repo) → `data/cleaned` (9 repo)
- **Thay đổi liên quan:** commit `7438e6d` — "update: enhance extractor and parser configurations for improved log handling" (26/11/2026)

## 1. Kết luận

Bảng số liệu **đúng về mặt đếm** nhưng **không phản ánh việc mất dữ liệu**. 289.007.644 dòng
`file_changes` bị loại được cấu thành từ ba nguồn khác nhau, trong đó 98,5% là hệ quả của
thay đổi cờ Git và một repo bị lỗi vận hành:

| Thành phần | commits | file_changes | % của phần bị loại |
|---|---:|---:|---:|
| Dữ liệu thô (`data/parquet`) | 6.292.332 | 311.421.006 | — |
| − Dòng từ merge commit (bị cleaner loại theo thiết kế) | 987.394 | 275.395.806 | 95,3% |
| − LLVM non-merge chưa từng được clean (thiếu `data/loc`) | 1.309.920 | 9.366.163 | 3,2% |
| − Nhiễu thực sự bị lọc (binary / 0 dòng / path / bot / ngày / trùng lặp) | 135.610 | 4.245.675 | 1,5% |
| = Dữ liệu sạch (`data/cleaned`) | 3.859.408 | 22.413.362 | 100% |

Tỷ lệ giữ lại thực tế trên 9 repo đã clean: **84,1%** file_changes non-merge — tương đương
**85,1%** của lần chạy 25/11. Hao hụt dữ liệu thật gần như bằng 0.

## 2. Phương pháp kiểm chứng

- Đếm `num_rows` từ footer Parquet của toàn bộ fragment (không scan dữ liệu):
  `data/parquet` = 21.214 file; `data/cleaned` = 17.936 file.
- Kết quả khớp chính xác bảng đang có:
  - raw: `6.292.332` commits, `311.421.006` file_changes
  - cleaned: `3.859.408` commits, `22.413.362` file_changes
- Đối chiếu `data/loc/_meta/run.json` (commits, rows, negative, max_loc) và log
  `data/_run_logs/{extract,loc,clean}_*.log`.
- Tách merge/non-merge bằng `size(parent_hashes) > 1` (broadcast semi-join trên `commit_hash`).
- So sánh với báo cáo `docs/report/2026-11-25_2309_processing_data_cleaning.md`.

## 3. Nguyên nhân 1 — Extractor bật merge commit (làm phồng raw)

So sánh `ingestion/extractor.py::build_git_command` giữa hai lần cào:

| Cờ Git | Lần 25/11 | Lần cào lại 26–27/11 | Hệ quả |
|---|---|---|---|
| merge | `--no-merges` | `--diff-merges=first-parent` | +987.394 commit; +275.395.806 file_change |
| rename | `--find-renames=50%` | `--no-renames` | rename = xoá + thêm → +790.150 dòng (2,2% non-merge) |
| thứ tự log | `--reverse --author-date-order` | mặc định (mới → cũ) | không đổi số dòng, chỉ đổi thứ tự ghi |
| khác | — | `--no-mailmap`, `--encoding=UTF-8`, `--no-show-signature` | không đổi số dòng |

Bằng chứng mirror không có dữ liệu mới: **commits non-merge = 5.304.938**, đúng bằng
`commits` raw của báo cáo 25/11. Toàn bộ phần tăng của raw đến từ merge commit.

Với `--diff-merges=first-parent`, một merge phát sinh numstat của **toàn bộ nhánh** so với
cha đầu tiên. Vì vậy merge chỉ chiếm 15,7% commit nhưng chiếm 88,4% dòng file_changes:

| Repo | Merge commits | FC từ merge | FC / merge |
|---|---:|---:|---:|
| llvm_llvm-project | 570.893 | 196.299.083 | 343,8 |
| torvalds_linux | 133.247 | 34.065.484 | 255,7 |
| microsoft_vscode | 50.968 | 16.603.727 | 325,8 |
| tensorflow_tensorflow | 33.183 | 12.936.242 | 389,8 |
| toàn bộ 10 repo | 987.394 | 275.395.806 | 278,9 |

`processing/cleaning.py` loại merge ở cả hai bảng (`parent_hashes <= 1` và `left_anti` trên
`merge_keys`), nên 275,4M dòng này **không bao giờ đi vào dữ liệu sạch**. Đây là hành vi đúng
về mặt phân tích churn (merge không tạo ra thay đổi dòng code mới, nó chỉ tích hợp nhánh),
nhưng làm cho phép so sánh "thô vs sạch" mất ý nghĩa.

## 4. Nguyên nhân 2 — LLVM không có trong dữ liệu sạch

- `data/parquet/repo=llvm_llvm-project`: **1.880.813** commit, **205.665.246** file_change
  (66,0% toàn bộ raw), trong đó 196.299.083 dòng đến từ merge.
- `data/loc/repo=llvm_llvm-project` **không tồn tại**; không có `clean_llvm_llvm-project.log`.
- Log `loc_llvm_llvm-project.log` dừng lúc `17:40:42` với:
  `java.io.IOException: There is not enough space on the disk`
  (`DiskBlockObjectWriter` spill khi chạy window `broadcast=False` trên 205M dòng).
- Hai lần retry (`loc_llvm_llvm-project_retry*.log`) tiếp tục lỗi
  `Py4JNetworkError ... ConnectionResetError` ở bước ghi `o55.parquet`.
- `clean_repository()` yêu cầu `data/loc` (`require_loc=True`), nên LLVM bị bỏ qua.

Chuỗi nhân quả: bật merge → LLVM raw tăng từ ~10M lên 205,7M dòng → shuffle/window của `loc`
làm đầy đĩa → không có `loc` → không có `cleaned` → bảng tổng hợp so 10 repo thô với 9 repo sạch.

## 5. Nguyên nhân 3 — Lọc nhiễu thực sự (nhỏ, đúng thiết kế)

Trên 9 repo đã clean: `26.659.037` dòng non-merge → `22.413.362` dòng sạch, loại **15,9%**
(tương đương 14,9% của lần 25/11). Chi tiết kiểm chứng trên `torvalds_linux`:

| Điều kiện | Số dòng bị loại |
|---|---:|
| binary (`added/deleted IS NULL`) | 1.744 |
| thay đổi 0 dòng | 10.067 |
| path rỗng | 0 |
| thư mục/hậu tố bị ignore | 25.391 |
| tài khoản bot | 15 |
| `author_date` ngoài [1990, now] | 6 |
| trùng lặp `(repo, commit_hash, file_path)` | 515 |
| **Còn lại (khớp đúng `data/cleaned`)** | **5.468.630** |

Các repo bị lọc mạnh là tensorflow (37,8% do `third_party/`, file sinh tự động), node (28,5%),
kubernetes (28,3%); các repo còn lại 0,3–13%.

## 6. Mức độ biến động so với lần 25/11

| Chỉ số | 25/11 | 29/11 | Δ | Δ% |
|---|---:|---:|---:|---:|
| commits thô | 5.304.938 | 6.292.332 | +987.394 | +18,6% |
| file_changes thô | 35.235.050 | 311.421.006 | +276.185.956 | +783,8% |
| commits sạch | 5.079.946 | 3.859.408 | −1.220.538 | −24,0% |
| file_changes sạch | 29.990.198 | 22.413.362 | −7.576.836 | −25,3% |
| tỷ lệ thô : sạch | 1,17 | 13,89 | — | — |

Nếu LLVM được clean với tỷ lệ giữ 84,1% (FC) và 96,6% (commit) như 9 repo còn lại:

- file_changes sạch ≈ **30.290.000** (so với 29.990.198 lần trước, +1,0%)
- commits sạch ≈ **5.124.800** (so với 5.079.946, +0,9%)

Tức là sau khi bù LLVM, dữ liệu sạch **gần như không đổi**; chỉ có "dữ liệu thô" bị phồng
8,8 lần do merge.

## 7. Phát hiện phụ — `loc_after` bị double count khi có merge

`processing/loc.py::compute_loc_from_file_changes` đọc **toàn bộ** raw (gồm merge) và cộng dồn
delta trên cây first-parent. Delta của một merge (diff so với cha đầu) bằng nguyên thay đổi của
nhánh, trong khi delta của từng commit trong nhánh cũng nằm trong cùng cây → phần thay đổi của
nhánh được tính **hai lần**.

Dấu hiệu trong `data/loc/_meta/run.json`:

| Repo | rows | loc_after < 0 | min_loc | max_loc |
|---|---:|---:|---:|---:|
| kubernetes_kubernetes | 7.060.487 | 371 | −3 | 1.356.239 |
| microsoft_vscode | 17.998.003 | 2.360 | −3 | 746.067 |

Với dữ liệu cũ (`--no-merges`) lỗi này không tồn tại. Cần chốt lại ngữ nghĩa `loc_after`
trước khi dùng cho mô hình.

## 8. Khuyến nghị

**P0 — Đồng bộ extractor và cleaner (chọn một hướng):**
- Khuyến nghị: quay lại `--no-merges` cho dataset churn, vì merge không tạo thay đổi dòng mới và
  cleaner đằng nào cũng loại 100% dòng merge. Nếu cần topology merge cho `loc`/đồ thị, lưu
  `commits` đầy đủ nhưng **không** sinh `file_changes` cho merge.
- Nếu giữ merge: thống kê raw phải tách `merge` / `non-merge`; không so tổng raw với cleaned.

**P0 — Hoàn tất LLVM:**
- Giải phóng đĩa, chạy lại `processing.loc` **sau khi loại merge** (≈9,4M dòng thay vì 205,7M),
  rồi chạy `processing.cleaning --repo llvm_llvm-project`.
- Nâng `--min-free-gb` (hiện 8 GB quá thấp so với spill) và kiểm tra dung lượng theo
  `spark.local.dir` trước khi chạy window.

**P1 — Gate hoàn tất dữ liệu:**
- `cleaning.py` phải assert tập repo cleaned == tập repo raw; thiếu repo nào thì fail rõ ràng.
- Sinh manifest `data/_meta/counts.json` (repo, dataset, rows, generated_at) ở mỗi stage để
  bảng thống kê không phải đếm tay và không lệch phạm vi.

**P2 — Rename & loc:**
- Ghi nhận `--no-renames`: rename = xoá + thêm, làm đứt lịch sử đường dẫn (ảnh hưởng
  `loc_after`, entropy theo file). Nếu cần liên tục đường dẫn, dùng `--find-renames` và lưu
  `old_file_path`.
- Trong `loc.py`, lọc merge (và binary/0 dòng) trước khi dựng sự kiện window, hoặc ghi rõ
  `loc_after` là "tổng delta trên cây first-parent **bao gồm merge**" và chấp nhận double count.

## 9. Phụ lục — Thống kê theo repo

| Repo | Commits thô | Merge commits | FC thô | FC từ merge | FC non-merge | Commits sạch | FC sạch | Giữ FC |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| godotengine_godot | 179.097 | 54.768 | 3.466.105 | 2.330.291 | 1.135.814 | 123.410 | 1.050.919 | 92,5% |
| kubernetes_kubernetes | 309.045 | 95.901 | 7.207.281 | 4.341.754 | 2.865.527 | 206.900 | 2.053.377 | 71,7% |
| llvm_llvm-project | 1.880.813 | 570.893 | 205.665.246 | 196.299.083 | 9.366.163 | 0 | 0 | 0% |
| microsoft_vscode | 365.455 | 50.968 | 18.100.031 | 16.603.727 | 1.496.304 | 291.583 | 1.331.409 | 89,0% |
| mozilla-firefox_firefox | 1.116.076 | 29.221 | 15.010.189 | 6.439.537 | 8.570.652 | 1.049.434 | 7.462.844 | 87,1% |
| nodejs_node | 239.346 | 15.134 | 6.632.226 | 2.218.600 | 4.413.626 | 220.534 | 3.155.423 | 71,5% |
| postgres_postgres | 110.133 | 208 | 502.952 | 29.310 | 473.642 | 109.812 | 465.476 | 98,3% |
| sqlite_sqlite | 37.899 | 3.871 | 285.024 | 131.778 | 153.246 | 34.025 | 152.741 | 99,7% |
| tensorflow_tensorflow | 306.652 | 33.183 | 14.981.649 | 12.936.242 | 2.045.407 | 213.670 | 1.272.543 | 62,2% |
| torvalds_linux | 1.747.816 | 133.247 | 39.570.303 | 34.065.484 | 5.504.819 | 1.610.040 | 5.468.630 | 99,3% |
| **Tổng** | **6.292.332** | **987.394** | **311.421.006** | **275.395.806** | **36.025.200** | **3.859.408** | **22.413.362** | **62,2%*** |

\* Tỷ lệ 62,2% tính trên cả LLVM (0% do chưa clean); nếu chỉ tính 9 repo đã clean là **84,1%**.
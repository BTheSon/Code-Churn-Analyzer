# ING-02 — Normalization, Cleaning and LOC Reconstruction

## 1. Objective

Xây dựng bước chuẩn hóa trong **ingestion**, chạy trước Kafka:

- Chuẩn hóa path/author.
- Làm sạch nhiễu theo FR-04.
- Tính `loc_after` theo first-parent.
- Phát ra **normalized file-change feed** và **normalized commit feed** đúng contract, để KFK-01 đóng gói event.

## 2. Background

Hiện tại các bước này nằm trong `processing/` và chạy batch trên Parquet:

- `processing/loc.py`: tính `loc_after` theo first-parent, ghi `data/loc`.
- `processing/cleaning.py`: lọc binary/0-line/merge/bot/generated/date, join LOC.
- `processing/path_rules.py`: normalize path + filter.
- `config/cleaning_rules.yaml`: rule.

Theo DEC-04, chuẩn hóa + LOC phải nằm trong ingestion trước Kafka. Task này chuyển/port logic đó sang ingestion (hoặc shared library) và định nghĩa normalized feed. Không tính churn/entropy.

## 3. Source of Truth

**Design document**

- `docs/Phan_tich_thiet_ke_he_thong.md`
  - §1.2.1 LOC/churn.
  - §2.4.1 Bảng 2.11.
  - §2.4.2 ghi chú LOC phải tính tại ingestion.
  - §2.5.1 luồng nạp.
- `docs/giá trị cần tính.md` §2, §3.
- `docs/ghi_chu_ky_thuat.md` §2.2, §5.5.

**Module docs**

- `ingestion/README.md` §7.
- `processing/README.md` §4.2, §4.5, §6.1, §6.2, §6.11.
- `ingestion/scripts/parser/README.md` §3, §6.

**Shared contracts**

- `contracts/normalized-file-change-contract.md`.
- `contracts/normalized-commit-contract.md`.
- `contracts/kafka-event-contract.md` (output tiêu thụ).
- `03-decision-log.md` DEC-04, DEC-05, DEC-06.

## 4. Current State

**Existing files**

- `processing/loc.py` (`build_loc`, `_number_forest`, `LOC_SCHEMA`).
- `processing/cleaning.py` (`clean_dataset`, `clean_file_changes`, `clean_commits`).
- `processing/path_rules.py` (`normalize_file_path`, `build_not_ignored_path_condition`).
- `config/cleaning_rules.yaml`.
- Parser output `data/parquet/repo=*/year=*/week_start=*/{commits,file_changes}`.

**Existing behavior**

- LOC: first-parent forest; `loc_after` có thể âm; `loc_confident=false` khi thiếu root.
- Cleaning:
  - binary (`added/deleted` NULL)
  - 0/0
  - ignored dirs/lockfile/generated suffix/binary extension
  - bot substrings
  - date bounds (>= 1990, không tương lai)
  - merge (`parent_hashes > 1`)
  - dedupe `(repo, commit_hash, file_path)`
- Chưa có whitespace-only; chưa gộp rename.

**Evidence**

- `processing/loc.py` docstring/algorithm.
- `processing/cleaning.py` `clean_file_changes`.
- `processing/path_rules.py`.
- `config/cleaning_rules.yaml`.

**Unknowns**

- Cách phát hiện whitespace-only (GAP-19).
- Cách gộp rename (GAP-19).
- Có tái sử dụng Spark trong ingestion hay port thuần Python? Task được chọn cách, nhưng phải đảm bảo LOC đúng và không phá bộ nhớ.

## 5. Scope

- Tạo module/library normalization trong `ingestion/` (hoặc shared package được import bởi ingestion).
- Port/adapt:
  - path normalize.
  - cleaning rules.
  - LOC first-parent.
  - merge/bot/date filters.
- Định nghĩa normalized feed:
  - iterator/stream hoặc dataset trung gian.
  - Không bắt buộc Parquet; có thể dùng cấu trúc do task chọn.
- Định nghĩa normalized commit feed cho KFK-01/ML-01:
  - `repo_id`, `commit_hash`, `parent_hashes`, `committed_at`, author, `subject`, `body`.
  - Chỉ commit còn ít nhất một file-change hợp lệ.
- CLI:
  - `python -m ingestion.<module> --repo ...`
  - `--force`, `--from`/`--to` nếu cần.
- Metadata:
  - `loc_confident`, `loc_negative`, `filtered_counts`, `run.json`.
- Test với fixture Git/Parquet nhỏ.
- Cập nhật README ingestion.

## 6. Out of Scope

- Gửi Kafka (KFK-01).
- Tính churn/entropy (MET-01).
- Ghi ClickHouse.
- Sửa parser schema (trừ khi cần đọc).
- Quyết định whitespace/rename policy nếu chưa chốt.

## 7. Input Contract

- Parser output:
  - `commits`: `repo`, `commit_hash`, `parent_hashes`, `author_date`, `author_name`, `author_email`, `subject`, `body`.
  - `file_changes`: `repo`, `commit_hash`, `file_path`, `author_date`, `author_name`, `author_email`, `added_lines`, `deleted_lines`, `loc_after` (NULL), `is_bugfix` (NULL), `churn_type` (NULL), `schema_version`, `updated_at`.
- `config/cleaning_rules.yaml`.
- `repo_id = owner_name`.

## 8. Output Contract

- Normalized feed theo `contracts/normalized-file-change-contract.md`:
  - `repo_id`, `commit_hash`, `file_path`, `committed_at`, `week_start`, `author_name`, `author_email`, `added_lines`, `deleted_lines`, `loc_after`, `loc_confident`, `is_bugfix`, `churn_type`, `schema_version`, `updated_at`.
- Normalized commit feed theo `contracts/normalized-commit-contract.md`:
  - `repo_id`, `commit_hash`, `parent_hashes`, `committed_at`, `author_name`, `author_email`, `subject`, `body`, `schema_version`, `updated_at`.
  - Chỉ commit còn ít nhất một file-change hợp lệ.
- Metadata:
  - `loc_rows`, `loc_negative`, `loc_null`, `loc_unconfident`.
  - `filtered` theo nhóm: binary, zero_lines, bot, ignored_path, merge, date.
  - `repo`, `run_at`, `duration`.
- Không ghi metric.

## 9. Functional Requirements

1. Chuẩn hóa `file_path` thống nhất cho LOC và cleaning.
2. Lowercase/trim `author_email`; trim `author_name`.
3. Tính `loc_after` trên raw **trước khi lọc**, theo first-parent.
4. Giữ `loc_after` âm/NULL; không xóa.
5. Áp dụng cleaning rules theo config.
6. Loại merge commit khỏi `file_changes` sau khi LOC.
7. Deduplicate theo khóa logic.
8. Sinh `week_start` từ `committed_at`.
9. Ghi metadata lọc.
10. Không tính churn/entropy.
11. Xử lý repo lỗi không chặn repo khác.
12. Phát normalized commit feed cho commit còn file-change hợp lệ.

## 10. Technical Constraints

- Không đổi `repo_id`, `committed_at`.
- Không thay NULL bằng 0.
- Không dùng thứ tự Kafka/file để tính LOC.
- Không ghi đè dữ liệu repo khác.
- Ghi atomic nếu tạo file.
- Ghi nhớ giới hạn RAM: LOC cần toàn bộ commit chain của repo; không nạp tất cả repo cùng lúc.
- Nếu dùng Spark, tạo session qua `processing.spark.create_spark_session` hoặc factory tương đương; cấu hình UTC.
- Không import `processing.loc` trực tiếp nếu điều đó tạo phụ thuộc vòng; có thể tách shared library.

## 11. Integration Requirements

- KFK-01 đọc normalized feed; contract là `normalized-file-change-contract` và `normalized-commit-contract`.
- ING-01 cung cấp raw/commits; nếu incremental, phải ghép được lịch sử cũ.
- Không phụ thuộc KFK-01.
- Nếu port LOC khác `processing/loc.py`, phải chứng minh cùng kết quả trên fixture.

## 12. Error Handling and Recovery

| Tình huống | Hành vi |
|---|---|
| Thiếu `commits`/`file_changes` | Skip repo + cảnh báo |
| LOC root thiếu first-parent | `loc_confident=false`; không chặn |
| `loc_after < 0` | Giữ, cảnh báo, metadata |
| Path rỗng | Loại + đếm |
| Config rule sai | Fail rõ |
| Repo lỗi | Không chặn repo khác |
| Crash khi ghi | Ghi qua temp/atomic; không publish dở |
| Incremental thiếu lịch sử | Fail/yêu cầu full; không tính LOC sai |

## 13. GAPs and Open Decisions

- **GAP-19 (BLOCKING):**
  - whitespace-only changes: cần diff/patch hoặc Git option; chưa chốt.
  - rename: hiện `--no-renames` tạo xóa + thêm; chưa chốt gộp path.
  - Nếu chưa chốt: implement phần còn lại + đánh dấu `UNRESOLVED`; không tuyên bố FR-04 hoàn tất.
- **GAP-11:** `churn_rel` khi `loc_after=0` thuộc MET-01; task này chỉ giữ `loc_after`.
- **GAP-20:** incremental semantics từ ING-01; nếu thiếu lịch sử, LOC có thể sai.
- **GAP-04:** đã chốt ingestion; task này thực thi.

## 14. Acceptance Criteria

- [ ] Path normalization thống nhất LOC/cleaning.
- [ ] Binary/0-line/merge/bot/generated/date được lọc theo config.
- [ ] `loc_after` đúng first-parent trên fixture.
- [ ] `loc_confident`/`loc_negative` được ghi.
- [ ] Deduplicate đúng khóa.
- [ ] `week_start` thứ Hai.
- [ ] Normalized feed khớp contract.
- [ ] Normalized commit feed khớp contract; chỉ commit còn file-change hợp lệ.
- [ ] Metadata lọc đầy đủ.
- [ ] Test fixture Git/Parquet nhỏ.
- [ ] Không tính churn/entropy.
- [ ] GAP-19 ghi rõ nếu chưa xử lý.

## 15. Definition of Done

- Code + test chạy được bằng môi trường ingestion.
- Không sửa ngoài phạm vi ingestion/shared library.
- Không chạy full ingestion trên repo lớn nếu chưa được phép.
- Handoff ghi rõ:
  - vị trí module,
  - format normalized feed,
  - cách port LOC,
  - filter counts,
  - GAP còn lại,
  - lệnh chạy.

## 16. Handoff Requirements

- File thay đổi.
- Interface/CLI.
- Normalized feed schema + ví dụ.
- Cách tính LOC và khác biệt (nếu có) so với `processing/loc.py`.
- Test đã chạy.
- GAP-19/20 status.
- Hướng dẫn KFK-01 tiêu thụ.

## 17. Context for a Fresh Coding Session

Bạn đang chuyển bước chuẩn hóa/LOC từ `processing/` sang ingestion theo DEC-04. Đọc `processing/loc.py`, `processing/cleaning.py`, `processing/path_rules.py`, `config/cleaning_rules.yaml`, `ingestion/README.md`, và `contracts/normalized-file-change-contract.md`. Mục tiêu là normalized feed trước Kafka, không phải metrics. Giữ `repo_id=owner_name`, `committed_at=author date`, NULL semantics. Whitespace/rename chưa chốt (GAP-19): không tự chọn, ghi rõ.


---

## 18. Handoff — ING-02 (2026-12-06)

**Outcome:** `PARTIALLY_COMPLETED` — phần độc lập đã xong, nhưng **GAP-19**
(whitespace/rename) và **GAP-25** (delta incremental) vẫn **BLOCKING**; **FR-04 chưa được
tuyên bố hoàn tất**. Theo **DEC-16**, không dùng `COMPLETED (scoped)` khi chưa có quyết định
của người dùng cho phạm vi rút gọn.

### File thay đổi

- `ingestion/normalization/` (mới):
  - `__init__.py`, `__main__.py`, `cli.py` — package + CLI `python -m ingestion.normalization`.
  - `spark.py` — SparkSession factory tương đương `processing.spark`, UTC, tmp trong project.
  - `paths.py` — port `normalize_file_path` + `build_not_ignored_path_condition`.
  - `loc.py` — port `number_forest` + `compute_loc_from_file_changes`.
  - `cleaning.py` — port cleaning + `filter_counts`.
  - `pipeline.py` — đọc parser Parquet, tính LOC, làm sạch, ghi atomic per-repo + metadata.
  - `feed.py` — map Parquet → contract (`repo_id`, `committed_at`) cho KFK-01/ML-01.
- `ingestion/requirements.txt` — thêm `pyspark>=4.0.0`.
- `ingestion/README.md` — thêm §8 (normalization/LOC), cập nhật mục kiểm thử và cấu trúc.
- `tests/ingestion/test_normalization.py` (mới) — fixture Parquet nhỏ + so sánh với `processing`.
- `docs/agent-tasks/data-pipeline/02-gap-register.md` — ghi hiện trạng ING-02 cho GAP-19/25.

### CLI

```powershell
.\processing\.venv\Scripts\python.exe -m ingestion.normalization --repo sqlite_sqlite
.\processing\.venv\Scripts\python.exe -m ingestion.normalization --repo sqlite_sqlite --force
.\processing\.venv\Scripts\python.exe -m ingestion.normalization --repo sqlite_sqlite --now 2026-12-06T00:00:00Z
```

- `--input-root` (mặc định `data/parquet`), `--output-root` (`data/cleaned`), `--rules`
  (`config/cleaning_rules.yaml`), `--repo` (lặp lại), `--force`, `--now`,
  `--driver-memory`, `--cores`, `--shuffle-partitions`, `--broadcast-forest`.
- Exit: `0` thành công/không repo, `1` repo lỗi, `2` config/CLI/thiếu pyspark.
- Một repo lỗi không chặn repo khác; mỗi repo ghi metadata riêng.

### Output và schema

```text
data/cleaned/file_changes/repo=<repo_id>/year=YYYY/week_start=YYYY-MM-DD/part-*.parquet
data/cleaned/commits/repo=<repo_id>/year=YYYY/week_start=YYYY-MM-DD/part-*.parquet
data/cleaned/_meta/repo=<repo_id>.json
data/cleaned/_meta/run.json
data/cleaned/_quarantine/<stamp>/...   (khi --force)
```

- Giữ tên cột vật lý cũ (`repo`, `author_date`) để registry SYNC-01/contract §9 dùng được;
  `feed.py` map sang `repo_id`/`committed_at` cho KFK-01.
- Cột file-change: `repo, commit_hash, file_path, author_date, author_name, author_email,
  added_lines, deleted_lines, loc_after, loc_confident, is_bugfix, churn_type, schema_version,
  updated_at, year, week_start`. Commit giữ `parent_hashes`, `subject`, `body`.
- `schema_version=1`; `updated_at` = thời điểm chạy normalization; `is_bugfix`/`churn_type` NULL.
- Ghi atomic: Spark ghi vào `_partial/<stamp>`, quarantine bản cũ (nếu `--force`), rồi rename
  `repo=<id>`; không đụng repo khác. Metadata ghi sau cùng.

### LOC port và bằng chứng tương đương

- Port nguyên thuật toán first-parent interval/window của `processing/loc.py`;
  tính LOC trên **raw trước khi lọc** (gồm cả merge) rồi mới loại merge/filter/join.
- `tests/ingestion/test_normalization.py::test_loc_matches_processing_implementation` chạy cả
  implementation mới và `processing.loc` trên cùng fixture, so sánh `number_forest` rows/summary
  và toàn bộ `(commit_hash, file_path) → (loc_after, loc_confident)`.
- `test_cleaning_matches_processing_implementation` so sánh kết quả cleaning với
  `processing.cleaning.clean_dataset` trên cùng fixture.
- Metadata LOC: `loc_rows_raw`, `loc_null`, `loc_negative`, `loc_unconfident`.

### Cleaning và metadata

- Normalize path (trim, bỏ `./`, gộp `//`); lowercase/trim email; trim name.
- Loại binary, 0/0, path rỗng, ignored dirs/lockfile/generated/binary ext, bot, date bounds
  (>= 1990, không tương lai theo `--now`/hiện tại); dedupe; loại merge khỏi file_changes;
  bỏ commit không còn file-change hợp lệ.
- `filtered` đếm độc lập từng nhóm: `merge`, `binary`, `zero_lines`, `empty_path`,
  `ignored_path`, `bot`, `date`, `duplicate_rows` (các nhóm có thể chồng lấn).
- `week_start` = thứ Hai UTC; `year` lấy theo `week_start`.

### GAP preflight (bổ sung theo DEC-16)

| GAP | Trạng thái | Ảnh hưởng AC | Blocking? | Cần quyết định | Phần độc lập |
|---|---|---|---|---|---|
| GAP-19 | OPEN | FR-04, cleaning AC | Có | whitespace-only/rename | Filter hiện có |
| GAP-25 | OPEN | incremental feed | Có | ghép delta với bootstrap | Normalize parser Parquet |

**Kết luận:** đã làm phần độc lập; không tuyên bố `COMPLETED`; trạng thái `PARTIALLY_COMPLETED`;
cần người dùng chốt GAP-19/GAP-25 trước khi hoàn tất.

### GAP còn lại

- **GAP-19 (BLOCKING):** whitespace-only chưa phát hiện (cần diff/patch); rename vẫn là xóa + thêm
  do `--no-renames`, không gộp path. Không tuyên bố FR-04 hoàn tất.
- **GAP-25 (BLOCKING):** pipeline chỉ đọc parser Parquet hiện có; delta của ING-01 chưa được parse
  hoặc ghép, nên commit incremental chưa vào normalized feed.
- `feed.py` chỉ cung cấp DataFrame loader theo contract; KFK-01 phải tự nhóm theo `commit_hash`
  và phát commit event trước file-change. Chưa có streaming iterator tối ưu bộ nhớ.

### Kiểm chứng đã chạy

- `.\processing\.venv\Scripts\python.exe -m pytest tests\ingestion\test_normalization.py -q`
  → `7 passed` (311.5s): LOC/cleaning equivalence với `processing`, filter counts,
  end-to-end Parquet + metadata, `--force`/quarantine, CLI exit 2.
- `.\ingestion\.venv\Scripts\python.exe -m pytest tests\ingestion -q`
  → `16 passed, 1 skipped` (module normalization skip vì `ingestion/.venv` chưa cài pyspark).
- `python -m ingestion.normalization --help` và `--input-root` thiếu → exit 2 đã kiểm tra thủ công.
- Không chạy normalization trên repo thật/lớn; không chạy full test suite processing.

### Môi trường

- Normalization cần PySpark 4.x. `ingestion/.venv` hiện chưa cài; đã khai báo trong
  `ingestion/requirements.txt`. Test Spark chạy bằng `processing/.venv` theo quy ước AGENTS
  ("use processing/.venv for Python tests").

---

### Cập nhật Handoff — ING-02 (2026-12-12)

**Outcome:** `COMPLETED` — `GAP-19` và `GAP-25` đã được chốt bởi `DEC-29`.

- `ingestion/normalization/deltas.py` (mới): đọc `extractor.state.json`, kiểm tra lịch sử bootstrap, gọi `churn-parser` cho từng delta incremental vào `data/parquet_deltas/<repo_id>/run=<run_id>/` (có cache `parsed.json`).
- `ingestion/normalization/pipeline.py`, `cli.py`: tự động union `bootstrap Parquet + delta Parquet` và dedupe theo `(repo, commit_hash)` / `(repo, commit_hash, file_path)` trước khi tính LOC first-parent; thêm `--raw-root`, `--delta-parquet-root`, `--delta-checkpoint-root`.
- `ingestion/README.md`: bổ sung ghi chú incremental delta (`DEC-29`) tại §8.
- `tests/ingestion/test_normalization.py`: thêm 2 test (`test_incremental_delta_merges_before_loc`, `test_incremental_delta_without_bootstrap_raises`) → **9 passed** (203.30s).

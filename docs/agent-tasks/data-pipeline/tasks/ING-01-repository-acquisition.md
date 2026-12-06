# ING-01 — Repository Acquisition and Incremental Raw Extraction

## 1. Objective

Hoàn thiện tầng thu thập Git để:

- Đọc cấu hình repository.
- Clone/fetch bare mirror an toàn.
- Trích xuất raw log cho **lần đầu** (bootstrap) và **commit mới** (incremental).
- Không tạo raw trùng, không phá checkpoint/parser hiện có.
- Ghi trạng thái vận hành rõ ràng.

## 2. Background

Hiện tại `ingestion/` đã có:

- `config/repos.yaml` + `ingestion/config.py`: đọc repo, sinh `repo_id = owner_name`.
- `ingestion/scripts/clone_repos.py`: clone `--mirror`, fetch `--prune`.
- `ingestion/extractor.py`: chạy `git log --numstat -z` ghi raw.
- `ingestion/scripts/extract_commits.py`: CLI.
- Rust parser tiêu thụ `history.raw` và giữ checkpoint theo fingerprint.

Vấn đề: mỗi lần chạy extractor vẫn đọc **toàn bộ** `git log --all`. Parser checkpoint chỉ resume trong cùng một raw fingerprint; raw mới làm checkpoint cũ không dùng được. Vì vậy FR-03 (chỉ xử lý commit mới) chưa được đáp ứng.

## 3. Source of Truth

**Design document**

- `docs/Phan_tich_thiet_ke_he_thong.md`
  - §2.2.1 FR-01, FR-02, FR-03.
  - §2.5.1 luồng nạp/cập nhật gia tăng.
- `docs/ghi_chu_ky_thuat.md`
  - §2.2 câu hỏi commit đến muộn/thứ tự.
  - §5.6 vận hành.

**Module docs**

- `ingestion/README.md` §4–§7.
- `ingestion/scripts/parser/README.md` §8 checkpoint/resume.

**Shared contracts**

- `contracts/normalized-file-change-contract.md` (identity/time).
- `03-decision-log.md` DEC-05, DEC-06; GAP-20 trong `02-gap-register.md`.

## 4. Current State

**Existing files**

- `config/repos.yaml`
- `ingestion/config.py`
- `ingestion/extractor.py`
- `ingestion/scripts/clone_repos.py`
- `ingestion/scripts/extract_commits.py`
- `ingestion/scripts/parser/*`

**Existing symbols**

- `ingestion.config.load_config`, `repo_id_for`.
- `ingestion.extractor.build_git_command`, `run_git_to_file`, `extract_repository`.
- `clone_repos` main flow.

**Existing behavior**

- Clone mirror nếu chưa có; fetch `+refs/*:refs/*` nếu có.
- Extractor chạy `git log --all --root --diff-merges=first-parent --no-renames ...`.
- Raw ghi `history.raw.partial` → rename khi Git exit 0.
- `overwrite_policy` mặc định `refuse`; `replace` chuyển raw cũ vào quarantine.
- Parser resume theo `raw_fingerprint`; raw mới ⇒ checkpoint cũ bị từ chối.

**Evidence**

- `ingestion/extractor.py` `build_git_command`.
- `ingestion/scripts/parser/README.md` §8.
- `docs/Phan_tich_thiet_ke_he_thong.md` FR-03.

**Unknowns**

- Chính sách force-push/rewrite lịch sử (GAP-20).
- Có cần raw delta hay raw snapshot mới?
- Có cần lưu `last_processed_commit` ngoài parser checkpoint?

## 5. Scope

- Thêm chế độ incremental cho extractor:
  - Xác định commit mới so với lần chạy trước.
  - Chỉ phát raw cho commit mới.
  - Không làm hỏng bootstrap.
- Lưu trạng thái incremental bền vững (file JSON atomic) cùng repo.
- CLI:
  - `--mode bootstrap|incremental` (hoặc tương đương).
  - `--since`/`--from-commit` nếu cần.
  - `--force-full` để rebootstrap.
- Xử lý force-push/rewrite theo chính sách được ghi rõ.
- Cập nhật README ingestion cho đúng argv hiện tại.
- Test cho bootstrap, incremental, rewrite, không commit mới.

## 6. Out of Scope

- Parser schema/thay đổi checkpoint format (trừ khi cần tương thích).
- Chuẩn hóa/LOC/cleaning (ING-02).
- Kafka/Spark/CH.
- Lịch chạy tự động (cron/scheduler).
- Sửa tài liệu thiết kế gốc.

## 7. Input Contract

- `config/repos.yaml`:
  - `repositories[]`: `name`, `clone_url`, `local_path`, `enabled`.
  - `extractor`: `git_executable`, `raw_root`, `overwrite_policy`, ...
- Mirror tại `local_path`.
- Trạng thái incremental (nếu đã có) tại `data/raw/<repo_id>/...` hoặc vị trí do task chọn.

## 8. Output Contract

- Mirror đã fetch.
- Raw:
  - Bootstrap: `data/raw/<repo_id>/history.raw`.
  - Incremental: raw delta (đường dẫn do task chốt) hoặc raw snapshot mới có đánh dấu.
- Status:
  - `extractor.status.json` (atomic) với `state`, `repo_id`, `mode`, `from_commit`, `to_commit`, `raw_path`, `raw_size_bytes`, `git_exit_code`, timestamps, `error_class`, `error_message`.
- Không ghi Parquet (parser làm).
- Không gửi Kafka.

## 9. Functional Requirements

1. Đọc repo enabled; bỏ qua repo disabled.
2. Clone mirror nếu chưa có; fetch nếu có.
3. Bootstrap: trích xuất toàn bộ lịch sử như hiện tại.
4. Incremental:
   - Xác định commit mới kể từ lần chạy trước.
   - Chỉ trích xuất commit mới.
   - Ghi raw theo cách parser có thể tiêu thụ mà không nhân đôi.
5. Không có commit mới: không tạo raw rỗng; ghi status `no_new_commits`.
6. Force-push/rewrite:
   - Phát hiện (ví dụ commit cũ không còn tồn tại).
   - Không trộn raw cũ/mới nếu không an toàn.
   - Đề xuất: yêu cầu `--force-full` và rebootstrap repo đó.
7. Một repo lỗi không chặn repo khác.
8. Exit code: 0 thành công/không commit mới; 1 lỗi repo; 2 config/CLI.

## 10. Technical Constraints

- Không dùng shell=True; argv cố định.
- Không nạp raw vào RAM.
- Ghi atomic: `.partial` → fsync/close → rename.
- Không sửa mirror của repo khác.
- Không chạy destructive (`git reset`, xóa mirror) nếu chưa có `--force-full`.
- Giữ `repo_id` từ `clone_url`; không đổi sang `owner/name`.
- Author date (`%aI`) cho `committed_at`; không đổi sang committer date.
- Không thay đổi parser checkpoint nếu không cần; nếu raw format đổi, ghi rõ ảnh hưởng.

## 11. Integration Requirements

- Parser (`ING-01` output) phải đọc được raw mới.
- ING-02 cần `commits` + `file_changes` đầy đủ cho LOC; incremental phải cung cấp đủ commit chain.
- Nếu incremental chỉ cung cấp delta, ING-02 phải biết ghép với lịch sử cũ.
- Không phụ thuộc Kafka/CH.

## 12. Error Handling and Recovery

| Tình huống | Hành vi |
|---|---|
| Git không có | Fail rõ, exit 1/2 |
| Mirror hỏng | Không tự xóa; báo |
| Fetch lỗi | Giữ mirror cũ; status failed |
| Git log lỗi | Giữ `.partial`; status failed |
| Không commit mới | Status `no_new_commits`; exit 0 |
| Force-push | Phát hiện + yêu cầu full rebootstrap |
| Crash giữa rename | `.partial` còn; không publish raw dở |
| Raw mới nhưng parser checkpoint cũ | Dừng; không trộn; hướng dẫn rebootstrap |

## 13. GAPs and Open Decisions

- **GAP-20 (BLOCKING):** cách phát hiện commit mới và xử lý force-push/rewrite.
  - Đề xuất: lưu `last_commit_hash` + `last_commit_date`; incremental dùng `git rev-list <last>..HEAD`/`git log <last>..`; nếu `last` không còn → `--force-full`.
- **GAP-05:** raw có cần header `schema_version`? Không thuộc task này.
- **GAP-19:** rename/whitespace thuộc ING-02.

Không tự chốt GAP-20; nếu chưa có quyết định, triển khai phần bootstrap + fetch + status, và ghi rõ incremental là `PARTIAL`.

## 14. Acceptance Criteria

- [ ] Bootstrap cho repo mới tạo raw + status giống hành vi hiện tại.
- [ ] Repo đã có mirror: fetch chạy, không clone lại.
- [ ] Incremental chỉ xử lý commit mới (kiểm tra bằng fixture).
- [ ] Không có commit mới: không tạo raw rỗng, status đúng.
- [ ] Force-push/rewrite có chính sách rõ, không âm thầm trộn raw.
- [ ] Exit code đúng.
- [ ] README ingestion mô tả đúng argv hiện tại.
- [ ] Test bootstrap/incremental/rewrite/no-new-commit.
- [ ] Không đổi schema parser/checkpoint nếu không cần.

## 15. Definition of Done

- Code + test chạy được bằng `ingestion/.venv`.
- Không sửa ngoài `ingestion/`.
- Không chạy full ingestion trên repo lớn nếu chưa được phép.
- Handoff ghi rõ: mode, file trạng thái, cách phát hiện commit mới, chính sách rewrite, lệnh chạy, test đã chạy.
- GAP-20 ghi rõ đã chốt/chưa chốt.

## 16. Handoff Requirements

Trong task file hoặc `docs/report/` (nếu được phép), ghi:

- File thay đổi.
- CLI mới + ví dụ.
- Vị trí/format trạng thái incremental.
- Cách xử lý force-push.
- Contract/parser compatibility.
- Test đã chạy + kết quả thật.
- GAP còn lại.

## 17. Context for a Fresh Coding Session

Bạn đang làm tầng thu thập Git. Repo hiện có clone/fetch mirror và extractor full-history; parser resume chỉ trong cùng raw. Nhiệm vụ là thêm incremental extraction mà không phá bootstrap/checkpoint. Đọc `ingestion/README.md`, `ingestion/extractor.py`, `ingestion/scripts/parser/README.md` §8, và GAP-20. Không đổi `repo_id`, không đổi author date, không đụng Kafka/processing. Nếu chưa chốt force-push, làm phần bootstrap + fetch + status trước và báo rõ.


---

## 18. Handoff — ING-01 (2026-12-06)

**Outcome:** `COMPLETED`. GAP-20 đã được người dùng chốt theo **DEC-15**; GAP-25 (tiêu thụ delta)
được tách riêng cho ING-02.

### File thay đổi

- `ingestion/extractor.py` — state incremental atomic, clone/fetch mirror, phát hiện commit mới,
  delta raw + `--not <mốc>`, phát hiện rewrite, `--force-full`, status mở rộng.
- `ingestion/config.py` — `RepoPaths` thêm `state_path` và `delta_dir`.
- `ingestion/scripts/clone_repos.py` — truyền `git_executable` qua clone/fetch/probe (mặc định
  `"git"`, CLI cũ không đổi).
- `ingestion/scripts/extract_commits.py` — `--mode`, `--force-full`, `--no-fetch`,
  `--from-commit`; exit code 0/1/2.
- `ingestion/README.md` — sửa argv §6.1 cho khớp code; thêm §6.3 incremental; cập nhật §9.
- `tests/ingestion/support.py`, `conftest.py`, `test_extractor_incremental.py` — fixture Git thật.
- `docs/agent-tasks/data-pipeline/03-decision-log.md` — DEC-15.
- `docs/agent-tasks/data-pipeline/02-gap-register.md` — GAP-20 → đã xử lý; thêm GAP-25.
- `docs/agent-tasks/data-pipeline/README.md` — cập nhật danh sách GAP.

### CLI và ví dụ

```powershell
.\ingestion\.venv\Scripts\python.exe -m ingestion.scripts.extract_commits --repo sqlite --mode bootstrap
.\ingestion\.venv\Scripts\python.exe -m ingestion.scripts.extract_commits --repo sqlite --mode incremental
.\ingestion\.venv\Scripts\python.exe -m ingestion.scripts.extract_commits --repo sqlite --mode bootstrap --force-full
```

- Mặc định `--mode bootstrap` (giữ hành vi cũ). `--force-full` luôn chạy bootstrap; status ghi
  `mode=bootstrap` cho lần chạy thực tế.
- `--from-commit` chỉ dùng với `incremental` và đúng một repo.
- Exit: `0` thành công hoặc `no_new_commits`; `1` lỗi repo (gồm `rewrite_detected`);
  `2` config/CLI.

### State và status

- `data/raw/<repo_id>/extractor.state.json` (atomic): `state_version=1`, `repo_id`,
  `bootstrap_raw`, `last_commit_hash`, `last_commit_author_date`, `tip_hashes`,
  `updated_at`, `runs[]`.
  Mỗi run gồm `run_id`, `mode`, `raw_path`, `from_commit`, `to_commit`, `commits`,
  `raw_size_bytes`, `created_at`.
- `data/raw/<repo_id>/deltas/<from12>-<to12>.raw` — raw delta cùng format, publish
  `.partial` → fsync → rename.
- `extractor.status.json` thêm `mode`, `from_commit`, `to_commit`, `commits_selected`;
  `state` ∈ `completed | no_new_commits | rewrite_detected | failed`.
- Không có commit mới: không tạo raw, status `no_new_commits`, exit 0.

### Phát hiện commit mới và rewrite

- State lưu `tip_hashes` (mọi ref tip đã xử lý) và `last_commit_hash`.
- Delta: `git log --all --stdin` với mỗi tip một dòng `^<hash>`; đếm bằng
  `git rev-list --all --stdin --count`. Cách này loại đúng lịch sử đã xử lý trên mọi nhánh,
  không phát lại commit của nhánh không chứa commit mốc.
- `--from-commit` thay toàn bộ tập tip bằng một commit mốc (có thể phát lại commit nhánh khác;
  dedupe thuộc tầng sau).
- Rewrite: mốc `last_commit_hash` là HEAD của mirror (nhánh mặc định). Nếu
  `git cat-file -e <mốc>^{commit}` thất bại hoặc `git for-each-ref --contains <mốc>` rỗng
  → `rewrite_detected`, exit 1, không tạo delta. Force-push feature branch không kích hoạt
  rebootstrap toàn repo.
- `--force-full`: quarantine raw/partial/log/status/state/deltas vào
  `data/raw/<repo_id>/quarantine/<timestamp>/` rồi bootstrap lại.

### Tương thích parser/contract

- Không đổi parser, checkpoint, schema Parquet, `repo_id`, `%aI`, argv cũ của bootstrap.
- Parser khóa checkpoint theo `raw_path + raw_size + SHA-256`; delta **không thể** resume
  checkpoint của `history.raw`. Đây là **GAP-25** cho ING-02: ghép bootstrap + delta trước LOC,
  hoặc parse delta với checkpoint/output root riêng rồi merge. ING-01 chỉ đảm bảo delta đúng
  format raw và manifest `runs[]`.
- Khi bootstrap lại, parser cũ sẽ từ chối checkpoint lệch raw (exit 2); cần rebootstrap parser
  thủ công.

### Kiểm chứng đã chạy

- `.\ingestion\.venv\Scripts\python.exe -m pytest tests\ingestion -q` → `16 passed`
  (bootstrap byte-equality với `git log` trực tiếp, incremental 3 commit, đa nhánh không phát lại,
  force-push feature branch, no-new, rewrite + force-full, thiếu state, `--from-commit`,
  clone mirror thiếu, cô lập lỗi nhiều repo, argv incremental, CLI default/exit 1/exit 2).
- Không chạy ingestion thật trên repo lớn.
- Không chạy `cargo test`: parser không thay đổi.

### GAP còn lại

- **GAP-25 (BLOCKING cho ING-02):** cách tiêu thụ delta (merge trước LOC hay parse riêng rồi merge
  dataset). Chưa chốt.
- Hạn chế đã biết: kiểm tra rewrite chỉ dựa trên commit mốc; commit cũ khác biến mất khỏi lịch sử
  nhưng mốc còn reachable sẽ không bị phát hiện. `--from-commit` cũ hơn state có thể phát lại
  commit đã xử lý (dedupe thuộc tầng sau).

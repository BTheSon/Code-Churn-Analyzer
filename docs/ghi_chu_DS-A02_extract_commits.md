# Ghi chú triển khai DS-A02 và extract_commits

**Ngày ghi chú:** 2026-11-19  
**Phạm vi:** Parser `git log --numstat`, dataclass bản ghi cấp file và refactor `ingestion/scripts/extract_commits.py` theo cấu trúc dự án hiện tại.

## 1. Những việc đã làm

### 1.1. `ingestion/models.py`

- Thêm dataclass `FileChange` biểu diễn một file bị thay đổi trong một commit.
- Các trường canonical theo Bảng 2.11:
  - `repo`
  - `commit_hash`
  - `file_path`
  - `committed_at`
  - `author_name`
  - `author_email`
  - `added_lines`
  - `deleted_lines`
- Thêm `is_binary: bool = False` làm metadata trung gian để nhận biết file nhị phân; không phải trường canonical của Bảng 2.11.
- Không thêm `loc_after` hay các trường ngoài phạm vi DS-A02.

### 1.2. `ingestion/numstat_parser.py`

- Thêm hàm `parse_numstat(...)` nhận output numstat và commit metadata.
- Mỗi dòng numstat tạo một `FileChange`.
- Chuyển `added`/`deleted` sang `int`, từ chối số âm và dòng sai định dạng.
- File nhị phân (`-\t-`) được biểu diễn:
  - `added_lines = 0`
  - `deleted_lines = 0`
  - `is_binary = True`
- Parser chỉ parse và gắn metadata; không lọc merge commit, không loại file nhị phân, không xử lý rename, không tính `loc_after`.

### 1.3. `tests/test_numstat_parser.py`

- Thêm test cho commit mẫu gồm `src/a.py`, `src/b.py`, `img/logo.png`.
- Xác nhận số dòng thêm/xóa, cờ file nhị phân và commit metadata.
- Kết quả: `3 passed`.

### 1.4. `ingestion/scripts/extract_commits.py`

- Refactor theo cấu trúc hiện tại của module ingestion:
  - Dùng `load_config`, `Repo`, `PROJECT_ROOT`, `ConfigError`, `DEFAULT_CONFIG_PATH` từ `clone_repos.py`.
  - CLI dùng `--config`, mặc định `config/repos.yaml`, thống nhất với `clone_repos.py`.
  - Lấy mirror theo `Repo.target` (resolve từ `local_path`), không dùng `path_repos` làm nguồn chính.
  - Output mặc định chuyển về `data/extracted`.
- Dùng `git log --all --reverse --numstat -z` với marker `COMMIT` và NUL để tách commit metadata khỏi numstat.
- Chỉ xuất các trường có sẵn từ Git:
  `repo`, `commit_hash`, `file_path`, `committed_at`, `author_name`, `author_email`, `added_lines`, `deleted_lines`.
- Không tính/không ghi `loc_after`, `is_bugfix`, `churn_type`, `schema_version`, `updated_at`; các trường này sẽ bổ sung ở bước sau.
- Bỏ heuristic `is_bugfix` khỏi script.
- Giữ các chức năng:
  - loại file nhị phân và file nhiễu,
  - external merge sort theo `committed_at`,
  - xuất JSONL mỗi repo một file,
  - chạy song song bằng `ProcessPoolExecutor`.
- Hỗ trợ chạy cả `python -m ingestion.scripts.extract_commits` và `python ingestion/scripts/extract_commits.py`.
- Lỗi cấu hình trả exit code `2`, thống nhất với `clone_repos.py`.

### 1.5. Tổ chức lại script và README

- Chuyển `clone_repos.py` và `extract_commits.py` vào `ingestion/scripts/` để tách script vận hành khỏi thư viện pipeline.
- Giữ `models.py`, `numstat_parser.py` trực tiếp trong `ingestion/` vì là thành phần pipeline dùng lại.
- Cập nhật đường dẫn `PROJECT_ROOT` trong `clone_repos.py` sau khi di chuyển.
- Cập nhật import của `extract_commits.py` cho cả chạy module và chạy trực tiếp.
- Viết lại `ingestion/README.md`: cấu trúc module, quan hệ giữa các file, mô tả từng script, tham số, output, schema JSONL và giới hạn hiện tại.

### 1.6. Kiểm tra đã chạy

- `python -m pytest tests/test_numstat_parser.py -q` → `3 passed`.
- Chạy thử end-to-end với mirror tạm:
  - parse đúng `added_lines`, `deleted_lines`;
  - output chỉ có 8 trường Git-derived;
  - loại đúng file nhị phân và `package-lock.json`;
  - giữ đúng author name chứa ký tự điều khiển và author email nguyên bản;
  - xử lý đúng path có dấu cách và ký tự Unicode.
- Đã xóa mirror, cấu hình và output tạm sau khi kiểm tra.

## 2. Vấn đề còn tồn đọng

1. **Nguồn `committed_at` chưa chốt**
   - Tài liệu yêu cầu chuẩn hóa UTC nhưng chưa xác nhận dùng author date hay committer date.
   - `ingestion/scripts/extract_commits.py` hiện dùng `%ct` (committer date).
   - Parser nhận `committed_at` từ nơi gọi và giữ nguyên, không tự chọn nguồn ngày hoặc chuyển timezone.

2. **Xử lý rename chưa được chốt**
   - Extractor đang dùng `--no-renames`.
   - Quy tắc chọn đường dẫn cũ/mới cho khóa `(repo, commit_hash, file_path)` vẫn là câu hỏi mở.

3. **Bộ lọc nhiễu chưa được đối chiếu chính thức**
   - Danh sách `NOISE_SUFFIXES`, `NOISE_FILES`, `NOISE_DIRS` hiện là cấu hình tạm trong code.
   - Cần chốt với quy tắc làm sạch/FR-04 trong tài liệu thiết kế.

4. **Các trường schema còn thiếu chưa được tính**
   - JSONL hiện chưa có `loc_after`, `is_bugfix`, `churn_type`, `schema_version`, `updated_at`.
   - Các trường này sẽ được tính/chuẩn hóa ở bước bổ sung.
   - Khi bổ sung cần đối chiếu DDL ClickHouse (`is_bugfix Bool`, `churn_type String DEFAULT ''`).

5. **Chưa có quy ước `churn_type`**
   - DDL ClickHouse khai báo `String DEFAULT ''`.
   - Cần chốt giá trị mặc định khi bổ sung trường này.

6. **`loc_after` với `--all` trên nhiều branch**
   - Hiện extractor chưa tính `loc_after`.
   - Khi triển khai cần chốt ngữ nghĩa lịch sử khi nhiều branch/tag chồng lấn.

7. **Đường dẫn Git đặc biệt**
   - Đã chuyển sang `git log -z` + NUL + marker `COMMIT`, path không còn bị phụ thuộc vào newline.
   - Vẫn cần kiểm thử thêm với repository thực tế có path chứa newline/tab nếu môi trường cho phép.

8. **Cấu hình `path_repos`**
   - `ingestion/scripts/extract_commits.py` không còn dùng `path_repos`; nguồn chính là `local_path` của từng repo.
   - `config/repos.yaml` vẫn còn trường `path_repos` với đường dẫn không khớp cấu trúc `data/repos`; cần dọn hoặc ghi rõ là không dùng.

9. **Môi trường test**
   - `pytest` chưa nằm trong `ingestion/requirements.txt`.
   - Môi trường toàn cục thiếu `PyYAML`, còn `.venv` của ingestion chưa có `pytest`.
   - Cần thống nhất cách cài dependency để chạy test và extractor trong cùng một môi trường.

10. **Tài liệu script khác**
    - `ingestion/README.md` đã được cập nhật cho cấu trúc `scripts/` và `extract_commits.py`.

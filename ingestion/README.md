# Ingestion — Kiến trúc Extractor + Raw Log Parser

Phần này mô tả kiến trúc và cách vận hành **bước thu thập dữ liệu một lần** (batch/offline) của
Code Churn Analyzer: clone Git mirror, trích xuất raw log, rồi chuyển raw log thành Parquet.

Module này **không** là service thường trực: không gửi Kafka, không chạy Spark job, không ghi
ClickHouse, không tính metric nghiệp vụ. Toàn bộ thành phần ở đây được chạy chủ động bằng tay
(hoặc bởi một job định kỳ bên ngoài) và có thể dừng/khởi động lại an toàn.

---

## 1. Kiến trúc

### 1.1. Mục tiêu

Tách dữ liệu Git thô khỏi logic tính toán để:

- **Một nguồn sự thật duy nhất**: raw log nguyên bản được giữ lại, mọi thay đổi cách diễn giải
  nằm ở parser và có thể chạy lại mà không cần clone/fetch lại.
- **Không phụ thuộc RAM**: repo lớn (Linux, Postgres…) có lịch sử hàng trăm MB log; cả hai bước
  đều chạy streaming, không nạp toàn bộ log vào bộ nhớ.
- **An toàn khi lỗi**: raw chỉ được công bố khi Git thành công; Parquet chỉ được công bố khi
  fragment đóng đủ footer; checkpoint đảm bảo chạy tiếp không nhân đôi dữ liệu.
- **Tách ngôn ngữ theo thế mạnh**: Python cho thao tác Git/CLI và cấu hình; Rust cho parse byte
  tốc độ cao và ghi Parquet.

### 1.2. Luồng dữ liệu

```text
config/repos.yaml
        │
        ▼
scripts/clone_repos.py  ──────────► data/repos/<name>/            (bare mirror)
        │
        ▼
scripts/extract_commits.py ───────► data/raw/<repo_id>/
        │                             ├── history.raw            (bootstrap, raw git log nguyên bản)
        │                             ├── deltas/<from>-<to>.raw (chỉ commit mới)
        │                             ├── extractor.state.json   (mốc incremental + manifest delta)
        │                             ├── extractor.status.json  (kết quả lần chạy)
        │                             └── extractor.log          (stderr của Git + sự kiện)
        ▼
scripts/parser (Rust crate `churn-parser`) ──► data/parquet/
        │                                       └── repo=<repo_id>/year=YYYY/week_start=YYYY-MM-DD/
        │                                             ├── commits/part-NNNNNN.parquet
        │                                             └── file_changes/part-NNNNNN.parquet
        └──────────────────────────────────────► data/checkpoints/<repo_id>/checkpoint.json
                                                 data/quarantine/<repo_id>/<timestamp>/...
```

Ba bước độc lập: mỗi bước chỉ đọc output của bước trước và có thể chạy lại riêng.

### 1.3. Ranh giới trách nhiệm

| Thành phần | Ngôn ngữ | Trách nhiệm | Không làm |
|---|---|---|---|
| `scripts/clone_repos.py` | Python | Clone/fetch bare mirror theo config | Không đọc hay sửa nội dung lịch sử |
| `scripts/extract_commits.py` + `extractor.py` | Python | Validate repo, chạy `git log`, ghi raw + status | Không parse, không lọc nhiễu, không đổi format |
| `scripts/parser` | Rust | Parse raw, chuẩn hóa thời gian, ghi Parquet | Không gọi Git, không tính metric |
| `config.py` | Python | Đọc config, sinh `repo_id`, tính layout đường dẫn | Không chạy tác vụ |
| `config/repos.yaml` | YAML | Danh sách repo + cấu hình hai bước | Không chứa dữ liệu lịch sử |

**Vì sao parser nằm trong `scripts/`:** parser là công cụ biên dịch dữ liệu chạy một lần, không
phải thư viện nghiệp vụ dùng lại. Đặt cạnh các script vận hành khác giúp toàn bộ phạm vi
"chạy tay" nằm trong một thư mục, tách khỏi `api/`, `processing/`, `storage/` và `frontend/`.

### 1.4. Hợp đồng dữ liệu giữa các bước

| Sản phẩm | Bên tạo | Bên đọc | Bất biến |
|---|---|---|---|
| `data/repos/<name>/` | `clone_repos.py` | extractor | Bare mirror, không working tree |
| `data/raw/<repo_id>/history.raw` | extractor (bootstrap) | parser | Chỉ xuất hiện sau khi Git exit 0; không bao giờ bị append; chỉ đổi khi bootstrap/--force-full |
| `data/raw/<repo_id>/deltas/<from>-<to>.raw` | extractor (incremental) | ING-02 / parser với checkpoint riêng | Chỉ chứa commit chưa xử lý; không thay `history.raw` |
| `extractor.state.json` | extractor | extractor | Ghi atomic; `last_commit_hash` + manifest `runs[]` |
| `extractor.status.json` | extractor | người vận hành | Ghi atomic; mô tả lần chạy gần nhất |
| `data/parquet/...` | parser | Spark/processing | Fragment bất biến, không append vào file đã đóng |
| `data/checkpoints/<repo_id>/checkpoint.json` | parser | parser | Ghi atomic; gắn với danh tính raw (size + SHA-256) |

### 1.5. Nguyên tắc thiết kế

- **Streaming**: extractor nối `stdout` của Git thẳng vào file; parser đọc theo buffer và token,
  chỉ giữ một commit trong bộ nhớ.
- **Atomic publish**: `.partial` → `flush`/`fsync`/`close` → `rename`. Không có file đích nửa vời.
- **Idempotent theo checkpoint**: resume bắt đầu tại ranh giới commit đã hoàn tất; fragment lạ
  hoặc dở dang bị chuyển vào `quarantine`, không xóa và không ghi trùng.
- **Dữ liệu phụ thuộc thời gian theo UTC**: `%aI` giữ offset gốc trong raw, parser chuẩn hóa sang
  UTC; `week_start` là thứ Hai (UTC) và `year` lấy theo `week_start`.
- **Lossless text**: path/author giữ nguyên UTF-8 hợp lệ; chỉ khi byte không phải UTF-8 mới escape
  `%` → `%25` và byte lỗi → `%XX` để không mất dữ liệu và có thể đảo ngược.
- **Không suy diễn nghiệp vụ**: `loc_after`, `is_bugfix`, `churn_type` để `NULL`; binary có
  `added_lines`/`deleted_lines` = `NULL` với quy ước NULL = binary.

---

## 2. Cấu trúc thư mục

```text
ingestion/
├── README.md
├── requirements.txt
├── config.py                      # Cấu hình extractor + repo_id + layout đường dẫn
├── extractor.py                   # Thư viện trích xuất raw log
├── normalization/                 # Chuẩn hóa + LOC + normalized feed (ING-02)
├── kafka_producer/                # Producer normalized feed -> Kafka (KFK-01)
├── models.py                      # (legacy) dataclass của luồng JSONL cũ
├── numstat_parser.py              # (legacy) parse numstat text của luồng JSONL cũ
└── scripts/
    ├── clone_repos.py             # Clone/fetch mirror
    ├── extract_commits.py         # CLI chạy extractor
    └── parser/                    # Rust crate `churn-parser`
        ├── Cargo.toml
        ├── src/
        │   ├── main.rs            # CLI
        │   ├── runner.rs          # Điều phối parse, flush, checkpoint/resume
        │   ├── raw_reader.rs      # Đọc token NUL theo buffer + offset tuyệt đối
        │   ├── grammar.rs         # State machine commit/numstat
        │   ├── schema.rs          # Schema Arrow cho hai dataset
        │   ├── writer.rs          # Ghi fragment Parquet atomic
        │   ├── checkpoint.rs      # Trạng thái resume
        │   ├── fingerprint.rs     # SHA-256 + canonical path
        │   ├── paths.rs           # repo_id, week_start, partition
        │   ├── config.rs          # Đọc section `parser`
        │   ├── model.rs           # Struct trung gian
        │   └── error.rs           # Phân loại lỗi + exit code
        └── tests/                 # Grammar, partition, Parquet, resume, CLI
```

**Quy ước:** file trực tiếp trong `ingestion/` là thư viện Python dùng lại; mọi thứ trong
`ingestion/scripts/` là công cụ chạy chủ động, gồm cả crate Rust.

---

## 3. Môi trường

- Python 3.10+, Git trong `PATH`.
- Rust toolchain (cargo) cho `scripts/parser`.
- PySpark 4.x cho bước chuẩn hóa/LOC (`ingestion/normalization`). Môi trường `processing/.venv`
  đã có sẵn; nếu dùng `ingestion/.venv` thì cài `pyspark` theo `requirements.txt`.
- `pyarrow` + `confluent-kafka` cho producer KFK-01. Producer **không** cần Spark; chạy được
  bằng `ingestion/.venv` sau khi cài `ingestion/requirements.txt`.

```powershell
python -m venv .\ingestion\.venv
.\ingestion\.venv\Scripts\python.exe -m pip install -r .\ingestion\requirements.txt
.\ingestion\.venv\Scripts\python.exe -m pip install pytest   # chỉ để chạy test
```

---

## 4. Cấu hình `config/repos.yaml`

```yaml
repositories:            # dùng chung cho clone_repos và extract_commits
  - name: sqlite
    clone_url: https://github.com/sqlite/sqlite.git
    local_path: data/repos/Sqlite
    enabled: true
    description: SQLite

extractor:               # Python đọc
  git_executable: git
  raw_root: data/raw
  overwrite_policy: refuse        # refuse | replace
  repository_path: null           # null => local_path của repo
  raw_output_path: null           # null => raw_root/<repo_id>/history.raw
  stderr_log_path: null           # null => raw_root/<repo_id>/extractor.log

parser:                  # Rust parser đọc
  raw_root: data/raw
  output_root: data/parquet
  checkpoint_root: data/checkpoints
  quarantine_root: data/quarantine
  read_buffer_bytes: 4194304
  target_fragment_bytes: 134217728
  max_rows_per_fragment: 500000
  max_buffered_bytes: 4294967296     # ưu tiên RAM để giảm số fragment
  max_buffered_rows: 20000000
  compression: zstd               # zstd | snappy | uncompressed
  compression_level: 3
  schema_version: 1
  resume_enabled: true
```

- Đường dẫn tương đối resolve từ thư mục gốc dự án.
- `repo_id = owner_name` suy ra từ `clone_url` (ví dụ `sqlite_sqlite`), fallback từ `name`;
  dùng thống nhất cho thư mục raw, status, partition `repo=` và cột `repo`.
- `repository_path`, `raw_output_path`, `stderr_log_path` chỉ dùng khi chọn đúng một repo.
- `path_repos` ở cấp cao nhất hiện **không được dùng**; nguồn chính là `local_path`.

---

## 5. Bước 1 — Clone mirror

```powershell
.\ingestion\.venv\Scripts\python.exe -m ingestion.scripts.clone_repos [--config PATH]
```

- Clone lần đầu `git clone --mirror`; các lần sau `git fetch --prune origin +refs/*:refs/*`.
- Không tạo working tree, không clone lại mirror hợp lệ, không tự xóa thư mục không hợp lệ.

Exit code: `0` thành công (hoặc không có repo enabled), `1` có repo lỗi, `2` cấu hình sai.

---

## 6. Bước 2 — Trích xuất raw log

### 6.1. Hành vi

- Trước khi trích xuất, clone `--mirror` nếu chưa có hoặc `git fetch --prune origin +refs/*:refs/*`
  nếu đã có (trừ khi dùng `--no-fetch`).
- Chạy Git với `stdout` ghi **trực tiếp** xuống file `.partial`, `stderr` ghi riêng vào
  `extractor.log`. Không dùng `capture_output`/`communicate`/`PIPE` cho raw.
- Chỉ `os.replace(.partial → đích)` khi Git exit code `0`; nếu lỗi thì giữ `.partial`
  để điều tra và ghi trạng thái `failed`.
- Không nối thêm vào `.partial` còn dở; chính sách overwrite do cấu hình quyết định.
- Ghi `extractor.status.json` (atomic) với `mode`, `state`, `repo_id`, `from_commit`,
  `to_commit`, `commits_selected`, `raw_path`, `raw_size_bytes`, `git_exit_code`, timestamps,
  `duration_seconds`, `error_class`, `error_message`.

Git argv (không shell, byte ổn định):

```text
git -c core.quotepath=false -c log.showSignature=false -c i18n.logOutputEncoding=UTF-8
    --no-pager -C <repo> log --all --root --diff-merges=first-parent --no-renames
    --no-mailmap --no-show-signature --encoding=UTF-8
    --format=--COMMIT--%x00%H%x00%P%x00%aI%x00%an%x00%ae%x00%s%x00%b
    --numstat -z --no-ext-diff --no-textconv --no-color
```

Chế độ `incremental` dùng thêm `--stdin` và ghi mỗi ref tip đã xử lý thành một dòng
`^<hash>` (loại toàn bộ lịch sử đã xử lý trên mọi nhánh, không chỉ một commit mốc).

### 6.2. Cách chạy

```powershell
.\ingestion\.venv\Scripts\python.exe -m ingestion.scripts.extract_commits --repo sqlite --mode bootstrap
.\ingestion\.venv\Scripts\python.exe -m ingestion.scripts.extract_commits --repo sqlite --mode incremental
.\ingestion\.venv\Scripts\python.exe -m ingestion.scripts.extract_commits --repo sqlite --mode bootstrap --force-full
```

| Tham số | Mặc định | Mô tả |
|---|---|---|
| `--config PATH` | `config/repos.yaml` | File cấu hình |
| `--repo NAME` | tất cả repo enabled | Lọc theo tên (lặp lại được) |
| `--git PATH` | từ config | Ghi đè Git executable |
| `--raw-root PATH` | từ config | Ghi đè thư mục raw |
| `--overwrite` | từ config | `refuse` hoặc `replace` |
| `--mode` | `bootstrap` | `bootstrap` (toàn bộ) hoặc `incremental` (chỉ commit mới) |
| `--force-full` | tắt | Quarantine raw/state/delta cũ rồi bootstrap lại |
| `--no-fetch` | tắt | Không clone/fetch; chỉ dùng mirror hiện có |
| `--from-commit HASH` | từ state | Ghi đè commit mốc; chỉ dùng với `incremental` và đúng một repo |

`replace`/`--force-full` chuyển raw/log/status/state/delta cũ vào
`data/raw/<repo_id>/quarantine/<timestamp>/` (không xóa) rồi chạy lại. Nhiều repo chạy tuần tự;
một repo lỗi không chặn repo khác.

Exit code: `0` thành công (kể cả `no_new_commits`), `1` có repo thất bại, `2` cấu hình/CLI sai.

### 6.3. Chế độ incremental

- `history.raw` chỉ do `bootstrap` tạo; `incremental` không sửa file này.
- Mỗi lần chạy ghi delta `deltas/<from12>-<to12>.raw` cùng định dạng raw log, publish qua
  `.partial` → fsync → rename.
- `extractor.state.json` (atomic) lưu `state_version`, `repo_id`, `bootstrap_raw`,
  `last_commit_hash`, `last_commit_author_date`, `tip_hashes` (mọi ref tip đã xử lý),
  `updated_at` và manifest `runs[]` (mỗi lần chạy: `run_id`, `mode`, `raw_path`,
  `from_commit`, `to_commit`, `commits`, `raw_size_bytes`, `created_at`).
- Delta loại lịch sử đã xử lý bằng `git rev-list/log --all --stdin` với các dòng `^<tip>`;
  nhờ vậy commit trên nhánh khác không bị phát lại.
- Không có commit mới: không tạo file raw, status `no_new_commits`, exit `0`.
- `--from-commit` ghi đè mốc; nếu chọn commit cũ hơn state, delta có thể phát lại commit đã xử lý
  (dedupe thuộc tầng sau). Không dùng tùy tiện.
- **Force-push/rewrite:** `last_commit_hash` là HEAD của mirror (nhánh mặc định). Nếu commit này
  không còn tồn tại hoặc không còn reachable từ bất kỳ ref nào, extractor dừng với status
  `rewrite_detected`, exit `1` và **không** trộn raw cũ/mới. Force-push một feature branch
  không kích hoạt rebootstrap toàn repo (các nhánh được theo dõi qua `tip_hashes`).
  Chạy `--mode bootstrap --force-full` để quarantine rồi tạo lại lịch sử gốc.
- **Tương thích parser:** parser khóa checkpoint theo `raw_path + size + SHA-256`, nên delta không
  thể resume tiếp checkpoint của `history.raw`. Delta phải được parse với checkpoint/output root
  riêng hoặc được ING-02 ghép với lịch sử bootstrap trước khi tính LOC. Task ING-01 không sửa
  parser/checkpoint.
- Khi bootstrap lại (do `--force-full` hoặc `replace`), checkpoint parser cũ sẽ không khớp raw mới
  và parser dừng với exit `2` — đây là hành vi an toàn có sẵn; cần rebootstrap parser thủ công.

### 6.4. Raw format (đã kiểm chứng trên Git 2.46)

```text
--COMMIT--\0<hash>\0<parents>\0<author_date>\0<author_name>\0<author_email>\0<subject>\0<body>\0
\n<added>\t<deleted>\t<path>\0            # record thường (LF chỉ đứng trước token đầu tiên)
<added>\t<deleted>\t\0<old>\0<new>\0      # rename (field path rỗng, tiếp theo old/new)
-\t-\t<path>\0                            # binary
```

- Commit không có thay đổi: token kế tiếp sau header là `--COMMIT--`.
- Token header có thể rỗng (ví dụ author email rỗng).
- `--COMMIT--` chỉ là marker tại ranh giới record, không phải bên trong path/rename.

---

## 7. Bước 3 — Parse raw thành Parquet

Chi tiết kiến trúc nội bộ, state machine và các bất biến resume: xem
[`scripts/parser/README.md`](scripts/parser/README.md).

### 7.1. Hành vi

- Đọc raw theo luồng có buffer, parse commit + file change, chuẩn hóa `author_date` sang UTC.
- `week_start` = thứ Hai của tuần chứa `author_date` (UTC); `year` lấy từ `week_start`.
- Ghi hai dataset `commits` và `file_changes` partition
  `repo=<repo_id>/year=YYYY/week_start=YYYY-MM-DD/{commits,file_changes}/part-NNNNNN.parquet`.
- Row được buffer **theo từng partition** trong RAM và chỉ flush tại ranh giới commit khi vượt
  ngưỡng (`max_buffered_bytes`/`max_buffered_rows`); không flush khi đổi partition, nên một tuần
  bị quay lại nhiều lần vẫn gộp vào ít fragment.
- Fragment ghi độc lập: `.partial` → đóng footer → `sync_all` → rename `.parquet`; không append
  vào file đã đóng, số part tăng dần kể cả khi partition quay lại.
- File nhị phân: `added_lines`/`deleted_lines` = `NULL` (quy ước NULL = binary).
- `loc_after`, `is_bugfix`, `churn_type` chưa được tính ⇒ `NULL`; `schema_version = 1`;
  `updated_at` = thời điểm flush fragment.

### 7.2. Schema Parquet

| `commits` | `file_changes` |
|---|---|
| `repo` (Utf8, non-null) | `repo`, `commit_hash`, `file_path` (non-null) |
| `commit_hash` (Utf8, non-null) | `author_date` (Timestamp us UTC) |
| `parent_hashes` (List\<Utf8\>, non-null) | `author_name`, `author_email` |
| `author_date` (Timestamp us UTC) | `added_lines`, `deleted_lines` (UInt64, nullable) |
| `author_name`, `author_email` | `loc_after` (UInt64, nullable) |
| `subject`, `body` (cho phép rỗng) | `is_bugfix` (Boolean, nullable), `churn_type` (Utf8, nullable) |
| | `schema_version` (UInt16), `updated_at` (Timestamp ms UTC) |

Metadata file: `churn.schema_version`, `churn.parser_version`; nén ZSTD theo cấu hình.

### 7.3. Checkpoint / resume

`data/checkpoints/<repo_id>/checkpoint.json` (tmp → fsync → rename) chứa:

- `checkpoint_version`, `parser_version`, `schema_version`, `repo`;
- `raw_path` canonical, `raw_size`, `raw_fingerprint` (SHA-256 hex);
- `byte_offset` tại ranh giới commit, `commits_completed`, `last_commit_hash`, `finished`;
- danh sách `fragments[]` đã publish.

Thứ tự flush: publish fragment → ghi checkpoint. Khi resume: checkpoint phải khớp danh tính raw
và version, nếu không thì dừng với exit `2` và không sửa dữ liệu. Nếu khớp, mọi `.parquet`/`.partial`
không có trong `fragments` bị chuyển vào `quarantine`, rồi seek tới `byte_offset` và đánh số part
tiếp theo. Crash giữa hai lần rename ⇒ cả hai fragment bị quarantine và replay, không nhân đôi.

### 7.4. Cách chạy

```powershell
cargo run --release --manifest-path ingestion\scripts\parser\Cargo.toml -- --config config\repos.yaml
cargo run --release --manifest-path ingestion\scripts\parser\Cargo.toml -- --raw data\raw\sqlite_sqlite\history.raw --repo-id sqlite_sqlite
```

| Tham số | Mô tả |
|---|---|
| `--config PATH` | File cấu hình chung |
| `--repo NAME` | Chỉ parse repo này (lặp lại được) |
| `--raw PATH --repo-id ID` | Chế độ một file; `ID` chỉ chứa `[A-Za-z0-9._-]` |
| `--output-root`, `--checkpoint-root` | Ghi đè đường dẫn |
| `--resume` / `--no-resume` | Bật/tắt resume |
| `--compression`, `--compression-level` | Ghi đè nén Parquet |

Exit code: `0` thành công, `1` lỗi parse/IO/Parquet, `2` cấu hình/CLI/checkpoint không khớp.

---

## 8. Bước 4 — Chuẩn hóa, làm sạch và LOC (ING-02)

Chạy **trước Kafka**, đọc parser output `data/parquet` và ghi normalized dataset `data/cleaned`:

- Tính `loc_after` theo first-parent trên **raw trước khi lọc** để không đứt chuỗi.
- Loại merge, binary (NULL lines), 0-line, path rỗng, ignored dirs/lockfile/generated/binary ext,
  bot và `author_date` ngoài `config/cleaning_rules.yaml`.
- Chuẩn hóa `file_path`, trim/lowercase `author_email`, trim `author_name`.
- Deduplicate theo `(repo, commit_hash, file_path)`.
- Thêm `week_start` (thứ Hai UTC) và `year` theo `week_start`.
- Giữ `repo_id = owner_name`, `author_date` = author date; `loc_after` NULL/âm được giữ,
  `is_bugfix`/`churn_type` để NULL.
- **Incremental delta (DEC-29):** nếu `data/raw/<repo_id>/extractor.state.json` có run
  `incremental`, tự động parse delta ra `data/parquet_deltas` (checkpoint riêng), union
  với bootstrap Parquet và dedupe trước khi tính LOC. Quy ước `--no-renames` + lọc `0/0`
  được giữ nguyên; mở rộng diff whitespace/rename để ở Stage 3.

Output (giữ tên cột vật lý của registry SYNC-01):

```text
data/cleaned/
├── file_changes/repo=<repo_id>/year=YYYY/week_start=YYYY-MM-DD/part-*.parquet
├── commits/repo=<repo_id>/year=YYYY/week_start=YYYY-MM-DD/part-*.parquet
├── _meta/repo=<repo_id>.json
├── _meta/run.json
├── _partial/<stamp>/                 (tạm, bị xóa sau khi publish)
└── _quarantine/<stamp>/...           (bản cũ khi dùng --force)
```

Metadata ghi `rows_file_changes`, `rows_commits`, `loc_rows_raw`, `loc_negative`,
`loc_unconfident`, `filtered` (merge/binary/zero_lines/empty_path/ignored_path/bot/date/
duplicate_rows), `forest`, `reference_time` và `unresolved_gaps`.

### 8.1. Cách chạy

```powershell
# processing/.venv có sẵn pyspark; ingestion/.venv cần cài requirements
.\processing\.venv\Scripts\python.exe -m ingestion.normalization --repo sqlite_sqlite
.\processing\.venv\Scripts\python.exe -m ingestion.normalization --repo sqlite_sqlite --force
.\processing\.venv\Scripts\python.exe -m ingestion.normalization --repo sqlite_sqlite \
    --now 2026-12-06T00:00:00Z
```

| Tham số | Mặc định | Mô tả |
|---|---|---|
| `--input-root` | `data/parquet` | Parser output |
| `--output-root` | `data/cleaned` | Normalized output |
| `--rules` | `config/cleaning_rules.yaml` | Cleaning rules |
| `--repo` | tất cả | Lọc `repo=<id>` (lặp lại được) |
| `--force` | tắt | Quarantine output cũ của repo rồi ghi lại |
| `--now` | hiện tại | Mốc ISO-8601 UTC cho date filter (tái lập test) |
| `--driver-memory`, `--cores`, `--shuffle-partitions` | `4g`, tất cả, `8` | Cấu hình Spark |
| `--broadcast-forest` | `auto` | Broadcast bảng first-parent khi ≤ 500k commit |

Exit code: `0` thành công/không có repo, `1` có repo lỗi, `2` config/CLI/thiếu pyspark.
Một repo lỗi không chặn repo khác.

### 8.2. Normalized feed cho KFK-01/ML-01

Parquet giữ tên cột cũ (`repo`, `author_date`) để SYNC-01 dùng registry hiện có. Lớp feed map
sang contract `normalized-file-change-contract` / `normalized-commit-contract`:

```python
from ingestion.normalization.feed import (
    load_normalized_commits,
    load_normalized_file_changes,
)

commits = load_normalized_commits(spark, output_root, repo_id)
changes = load_normalized_file_changes(spark, output_root, repo_id)
# commits: repo_id, commit_hash, parent_hashes, committed_at, ...
# changes: repo_id, commit_hash, file_path, committed_at, week_start, loc_after, ...
```

KFK-01 phải phát `commit` event trước các `file_change` event của cùng `commit_hash`; thứ tự
event không dùng để tính LOC (LOC đã tính ở bước này).

### 8.3. Giới hạn đã biết

- **GAP-19 (DEC-29):** whitespace-only và gộp rename được hoãn sang Stage 3. Pipeline giữ `--no-renames` (rename thành xóa + thêm) và **không** loại whitespace-only.
- **GAP-25 (DEC-29):** `ING-02` hỗ trợ ghép delta incremental của `ING-01` trước khi tính LOC và xuất lại `data/cleaned` của repo; `KFK-01 --mode incremental` vẫn phát lại normalized feed của repo và dựa vào chống trùng ở tầng sau.

---

## 9. Bước 5 — Phát normalized feed sang Kafka (KFK-01)

Đọc normalized dataset `data/cleaned` và phát hai loại event lên topic `commits.raw` theo
`contracts/kafka-event-contract.md` (DEC-17):

- Với mỗi commit còn ít nhất một file-change hợp lệ: phát `commit` event **trước**, rồi các
  `file_change` event của cùng `commit_hash`.
- Key = `repo_id`; `schema_version=1`; `event_id` deterministic
  (`sha256(repo_id:commit_hash:commit)` hoặc `sha256(repo_id:commit_hash:file_path)`).
- `file_change.payload.is_bugfix` = `NULL` khi chưa có label (GAP-06); producer **không** phát
  label event.
- Đọc bằng pyarrow theo từng partition tuần, nên bộ nhớ bị chặn theo tuần; không cần Spark.

### 9.1. Cách chạy

Tạo topic (một lần):

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic commits.raw --partitions 1 --replication-factor 1
```

```powershell
# Dry-run: serialize + đếm event, không gửi
.\ingestion\.venv\Scripts\python.exe -m ingestion.kafka_producer --dry-run --repo sqlite_sqlite

# Gửi thật
.\ingestion\.venv\Scripts\python.exe -m ingestion.kafka_producer --repo sqlite_sqlite
```

| Tham số | Mặc định | Mô tả |
|---|---|---|
| `--repo` | tất cả | Chỉ phát repo được chọn (lặp lại được) |
| `--mode` | `bootstrap` | `bootstrap` và `incremental` hiện đọc cùng normalized feed của repo |
| `--dry-run` | tắt | Serialize/đếm, không gửi Kafka |
| `--output-root` | `data/cleaned` | Normalized Parquet |
| `--bootstrap-servers`, `--topic`, `--acks`, `--retries`, `--security-protocol` | env | Ghi đè cấu hình |
| `--no-idempotence` | tắt | Tắt `enable.idempotence` |
| `--progress-every` | `1000` | Log tiến độ mỗi N commit (0 = tắt) |
| `--log-level` | `INFO` | Mức log |

Biến môi trường: `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC` (mặc định `commits.raw`),
`KAFKA_SECURITY_PROTOCOL`, `KAFKA_ACKS` (mặc định `all`), `KAFKA_RETRIES`,
`KAFKA_IDEMPOTENCE` (mặc định `true`), `KAFKA_LINGER_MS`, `KAFKA_BATCH_SIZE`,
`KAFKA_DELIVERY_TIMEOUT_MS`, `KAFKA_REQUEST_TIMEOUT_MS`, `KAFKA_FLUSH_TIMEOUT_S`.

Exit code: `0` thành công/không có repo, `1` lỗi feed/gửi, `2` config/CLI/thiếu thư viện.

### 9.2. Giới hạn đã biết

- **GAP-06 (DEC-24):** nhãn `is_bugfix` do `ML-01` phân loại và xuất ra Parquet `data/labels/commit_labels/`, nên producer gửi `NULL` cho trường này.
- **GAP-25 (DEC-29):** normalized feed chưa tách delta sau `ING-02`; `--mode incremental` phát lại normalized feed của repo.
- Không tuyên bố exactly-once end-to-end; producer dùng idempotent producer + `event_id`
  deterministic để consumer dedupe.

---

## 10. Legacy: `models.py` / `numstat_parser.py`

Hai file này thuộc luồng JSONL cũ (parse numstat text, `committed_at` theo committer date).
Pipeline mới dùng raw log + Rust parser nên **không** còn đường code nào gọi chúng.
Giữ lại để tham chiếu và không được đưa trở lại luồng chính khi chưa có quyết định mới.

---

## 11. Kiểm thử

```powershell
.\ingestion\.venv\Scripts\python.exe -m pytest tests\ingestion -q   # extractor, không cần Spark
.\processing\.venv\Scripts\python.exe -m pytest tests\ingestion\test_normalization.py -q
.\processing\.venv\Scripts\python.exe -m pytest tests\ingestion\test_kafka_producer.py -q
cargo test --manifest-path ingestion\scripts\parser\Cargo.toml
```

Integration test producer (cần Kafka thật, tạo topic tạm rồi xóa):

```powershell
$env:KAFKA_INTEGRATION="1"
.\processing\.venv\Scripts\python.exe -m pytest tests\ingestion\test_kafka_producer_integration.py -q
```

- `tests/ingestion/support.py` tạo source repository và bare mirror Git thật trong thư mục tạm.
- Test extractor kiểm tra bootstrap, incremental (chỉ commit mới), không có commit mới, phát hiện
  rewrite và `--force-full`, state/status JSON, clone mirror còn thiếu, cô lập lỗi giữa nhiều repo,
  và exit code CLI.
- Test parser (Rust) kiểm tra grammar byte, partition tuần giao năm, null của cột chưa tính,
  metadata Parquet, checkpoint/resume và quarantine.
- Test processing/integration dùng `processing/.venv` theo README tương ứng.

---

## 12. Phạm vi không thuộc module

- Spark Structured Streaming, ClickHouse writer, ML/metric.
- Tính metric nghiệp vụ (`loc_after`, `is_bugfix`, entropy, risk score).
- API và giao diện.

# churn-parser — Kiến trúc Rust Parser

Crate `churn-parser` là bước thứ ba của luồng ingestion một lần: đọc
`data/raw/<repo_id>/history.raw` (raw `git log --numstat -z`) và ghi hai dataset Parquet
`commits` + `file_changes` partition theo `repo/year/week_start`.

- **Đầu vào**: raw log nguyên bản do `scripts/extract_commits.py` tạo ra.
- **Đầu ra**: fragment Parquet bất biến + checkpoint JSON.
- **Không làm**: gọi Git, ghi Kafka/ClickHouse, tính metric nghiệp vụ, chạy như service thường trực.

Thiết kế ưu tiên ba tính chất: **streaming** (không nạp cả raw vào RAM), **atomic** (không công bố
file dở dang) và **resume idempotent** (chạy lại không nhân đôi dữ liệu).

---

## 1. Luồng thực thi

```text
main.rs (clap)
   │  đọc config, áp override CLI, chọn repo hoặc chế độ --raw/--repo-id
   ▼
runner::run(RunOptions)
   │
   ├─ fingerprint::sha256_file + canonical_path     ← danh tính raw
   ├─ checkpoint::load / validate / quarantine      ← resume
   ├─ File::open + seek(byte_offset)
   ▼
grammar::LogParser  ──► raw_reader::TokenReader     ← đọc NUL token theo buffer
   │  mỗi vòng: ParsedCommit { record, changes, start_offset, end_offset }
   ▼
runner: gom row theo partition đang hoạt động
   │  flush khi đổi partition / vượt ngưỡng / kết thúc
   ▼
writer::DatasetWriter::flush
   │  part-NNNNNN.parquet.partial → close → sync_all → rename .parquet
   ▼
checkpoint::Checkpoint::save (tmp → fsync → rename)
```

Thứ tự publish luôn là **fragment trước, checkpoint sau**. Nếu tiến trình chết giữa hai bước,
checkpoint vẫn trỏ về ranh giới commit cũ; lần chạy sau sẽ coi các fragment không có trong
checkpoint là rác, chuyển vào quarantine rồi parse lại — không bao giờ có dữ liệu trùng.

---

## 2. Phân chia module

| Module | Trách nhiệm | Ghi chú thiết kế |
|---|---|---|
| `main.rs` | CLI, đọc config, chọn repo, in tổng kết, exit code | Mỏng; toàn bộ logic nằm trong `runner` |
| `config.rs` | Đọc section `parser`, resolve đường dẫn, validate | `serde_yaml` chỉ dùng cho file nội bộ tin cậy |
| `runner.rs` | Điều phối parse → buffer → flush → checkpoint/resume | Nơi duy nhất quyết định ranh giới flush |
| `raw_reader.rs` | Đọc token kết thúc bằng NUL, giữ offset tuyệt đối | Dùng `BufReader::fill_buf`/`consume`, không `read_to_end` |
| `grammar.rs` | State machine commit header + numstat | Chỉ nhận marker tại ranh giới record |
| `model.rs` | `CommitRecord`, `FileChangeRecord`, `ParsedCommit` | Không chứa logic IO |
| `paths.rs` | `repo_id`, `week_start`, `Partition`, escape text | Thuần hàm, dễ test |
| `schema.rs` | Schema Arrow của hai dataset + metadata key | Một nguồn sự thật cho writer và test |
| `writer.rs` | Đóng gói `RecordBatch`, ghi fragment atomic | Không append file đã đóng |
| `checkpoint.rs` | Struct checkpoint + load/save atomic | Gắn chặt với `PARSER_VERSION` |
| `fingerprint.rs` | SHA-256 theo chunk + canonical path | Đọc streaming 1 MiB/lần |
| `error.rs` | `ParserError` + ánh xạ exit code | `Config`/`Checkpoint` → 2, còn lại → 1 |

---

## 3. Định dạng raw và state machine

Raw do Git sinh ra với `--format` chứa NUL và `--numstat -z`. Extractor hiện dùng
`--diff-merges=first-parent --no-renames`, log theo thứ tự mặc định (mới nhất trước),
nên dữ liệu thực tế có thêm merge commit và rename được tách thành xóa + thêm:

```text
--COMMIT--\0<hash>\0<parents>\0<aI>\0<an>\0<ae>\0<subject>\0<body>\0
\n<added>\t<deleted>\t<path>\0            # record thường
<added>\t<deleted>\t\0<old>\0<new>\0      # legacy rename (raw cũ --find-renames)
-\t-\t<path>\0                            # binary
```

Các điểm dễ sai đã được xử lý tường minh:

- **Marker chỉ có nghĩa ở ranh giới record.** Sau khi đọc xong các change của một commit, token
  kế tiếp nếu đúng `--COMMIT--` thì là commit mới; nếu một path/rename *tình cờ* bằng
  `--COMMIT--` thì vẫn là dữ liệu hợp lệ.
- **LF tuỳ chọn ở đầu token numstat đầu tiên.** Git 2.46 đặt một `\n` trước token đầu của commit;
  parser bỏ đúng một LF, không bỏ LF trong path.
- **Rename** (chỉ còn trong raw cũ dùng `--find-renames`) có field path rỗng rồi tới token
  `old` và `new`; parser chỉ lưu path đích (schema tối thiểu, không có `old_file_path`).
  Với `--no-renames` hiện hành, rename là hai record thường: xóa path cũ, thêm path mới.
- **Merge** (`--diff-merges=first-parent`) có nhiều parent trong `%P` và numstat so với
  cha đầu tiên; parser không phân biệt merge với commit thường.
- **Binary** là `-\t-\t<path>` ⇒ `added_lines`/`deleted_lines` = `NULL` (quy ước NULL = binary).
  Trộn `-` với số là lỗi format.
- **Commit rỗng** không có token change; token kế tiếp là marker hoặc EOF.
- **Field header rỗng** (ví dụ author email) là hợp lệ — parser đọc đủ 7 token theo vị trí.
- **Token không có NUL cuối ở EOF** ⇒ lỗi "raw bị cắt cụt" kèm offset, không im lặng bỏ qua.

`ParsedCommit.start_offset` là offset của marker; `end_offset` là offset bắt đầu marker kế tiếp
(hoặc `raw_size` ở EOF). Hai offset này là cơ sở cho checkpoint.

---

## 4. Streaming và offset

`TokenReader` bọc `BufReader` với `read_buffer_bytes` (mặc định 1 MiB) và trả về
`Token { bytes, start, end }`, trong đó `start/end` là offset tuyệt đối trong raw. Nhờ vậy:

- Không cần đọc lại từ đầu khi resume; `File` được `seek(byte_offset)` trước khi tạo parser.
- Checkpoint có thể ghi chính xác "đã xử lý tới đâu" tại ranh giới commit.
- Bộ nhớ chỉ gồm: buffer đọc, token hiện tại, một commit và các row của partition đang mở.

Sau khi resume, parser yêu cầu token đầu tiên phải là `--COMMIT--` (hoặc EOF nếu raw rỗng/đã xong).
Checkpoint chỉ được ghi tại ranh giới commit nên điều kiện này luôn đúng với dữ liệu do chính
parser tạo ra.

---

## 5. Chuẩn hóa dữ liệu

- **Thời gian**: `%aI` (RFC3339 kèm offset) được parse rồi đổi sang `DateTime<Utc>`. Raw giữ
  offset gốc; Parquet chỉ chứa UTC.
- **Tuần**: `week_start = date - số ngày kể từ thứ Hai`, `year = week_start.year()`.
  Ví dụ `2021-01-01` → `week_start=2020-12-28`, `year=2020`.
- **Text lossless**: nếu bytes là UTF-8 hợp lệ thì giữ nguyên; nếu không, escape `%` → `%25` và
  từng byte lỗi → `%XX` (chữ hoa). Áp dụng cho `file_path` và các field text lấy từ header
  (`author_name`, `author_email`, `subject`, `body`). Cách này không làm hỏng tiếng Việt/Unicode
  hợp lệ và vẫn biểu diễn được path Latin-1 cũ.
- **Parent**: `%P` tách theo khoảng trắng; commit root có danh sách rỗng.

---

## 6. Schema Parquet

### `commits`

| Cột | Kiểu | Nullable |
|---|---|---|
| `repo` | Utf8 | không |
| `commit_hash` | Utf8 | không |
| `parent_hashes` | List\<Utf8\> | không (list có thể rỗng) |
| `author_date` | Timestamp(us, "UTC") | không |
| `author_name`, `author_email` | Utf8 | không (cho phép rỗng) |
| `subject`, `body` | Utf8 | không (cho phép rỗng) |

### `file_changes`

| Cột | Kiểu | Nullable | Ghi chú |
|---|---|---|---|
| `repo`, `commit_hash`, `file_path` | Utf8 | không | `file_path` là path đích |
| `author_date` | Timestamp(us, "UTC") | không | |
| `author_name`, `author_email` | Utf8 | không | |
| `added_lines`, `deleted_lines` | UInt64 | **có** | `NULL` = binary |
| `loc_after` | UInt64 | có | luôn `NULL` (chưa tính) |
| `is_bugfix` | Boolean | có | luôn `NULL` |
| `churn_type` | Utf8 | có | luôn `NULL` |
| `schema_version` | UInt16 | không | hiện là `1` |
| `updated_at` | Timestamp(ms, "UTC") | không | thời điểm flush fragment |

Metadata file: `churn.schema_version`, `churn.parser_version`. Nén mặc định ZSTD level 3
(config được `snappy`/`uncompressed`).

Partition:

```text
<output_root>/repo=<repo_id>/year=YYYY/week_start=YYYY-MM-DD/{commits,file_changes}/part-NNNNNN.parquet
```

---

## 7. Ghi fragment

- Row được gom vào buffer **theo từng partition** (`BTreeMap<Partition, PartitionBuffer>`), không
  flush khi đổi partition. Điều này tránh fragment explosion khi thứ tự commit nhảy qua lại giữa
  các tuần (log mặc định xếp theo commit date nhưng partition dùng author date, nên vẫn bounce).
- Flush chỉ xảy ra tại ranh giới commit, khi:
  - buffer của **một partition** đạt `max_rows_per_fragment` hoặc `target_fragment_bytes`;
  - hoặc tổng buffer đạt `max_buffered_bytes`/`max_buffered_rows` → flush các partition lớn nhất
    trước, dừng khi còn ≤ 50% ngưỡng (low-watermark);
  - hoặc kết thúc/`stop_after_commits` → flush toàn bộ.
- Mỗi đợt flush ghi tối đa một fragment cho `commits` và một cho `file_changes` **trên mỗi
  partition có row**, sau đó save checkpoint đúng một lần. Một commit không bao giờ bị tách giữa
  hai fragment.
- File ghi vào `part-NNNNNN.parquet.partial`, đóng footer, `sync_all`, rồi rename thành
  `part-NNNNNN.parquet`. Số part được tính bằng cách quét file `part-*.parquet` hiện có và +1,
  nên partition có thể quay lại (author date không monotonic theo thứ tự log) mà không ghi đè.
- Thứ tự partition khi flush là thứ tự `BTreeMap` (repo, year, week_start) để kết quả tái lập được.
- Ước lượng bytes chỉ để quyết định ngưỡng; kích thước thật lấy từ metadata sau khi ghi.

---

## 8. Checkpoint và resume

Checkpoint nằm tại `<checkpoint_root>/<repo_id>/checkpoint.json`, ghi atomic (tmp → fsync → rename)
dạng JSON compact (không pretty-print) để giảm kích thước khi số fragment lớn. Checkpoint chỉ được
save sau mỗi đợt flush và khi kết thúc; `RunSummary.checkpoint_saves` cho biết số lần save.

```json
{
  "checkpoint_version": 1,
  "parser_version": "0.1.0",
  "schema_version": 1,
  "repo": "sqlite_sqlite",
  "raw_path": ".../history.raw",
  "raw_size": 123,
  "raw_fingerprint": "sha256...",
  "byte_offset": 456,
  "commits_completed": 10,
  "last_commit_hash": "...",
  "finished": false,
  "fragments": [
    {
      "dataset": "commits",
      "relative_path": "repo=.../year=2020/week_start=2020-12-28/commits/part-000001.parquet",
      "rows": 5,
      "size_bytes": 1024,
      "first_commit": "...",
      "last_commit": "..."
    }
  ],
  "updated_at": "2026-11-22T10:00:00Z"
}
```

### Quy tắc resume

1. Nếu checkpoint tồn tại, phải khớp **tất cả**: `checkpoint_version`, `parser_version`,
   `schema_version`, `repo`, raw path canonical, `raw_size`, `raw_fingerprint`, và
   `byte_offset <= raw_size`. Sai bất kỳ mục nào ⇒ exit `2`, không sửa output.
2. `finished = true` ⇒ chỉ kiểm tra các fragment được ghi trong checkpoint còn tồn tại, rồi trả về
   ngay. Nếu resume bị tắt ⇒ exit `2`.
3. Checkpoint chưa xong ⇒ mọi `.parquet`/`.partial` dưới thư mục repo mà không có trong
   `fragments` bị chuyển vào `<quarantine_root>/<repo_id>/<timestamp>/` (giữ nguyên cây thư mục),
   sau đó seek tới `byte_offset` và đánh số part tiếp theo.
4. Không có checkpoint nhưng output của repo đã có file ⇒ exit `2` (không tự đoán trạng thái).
5. `resume_enabled = false` ⇒ nếu đã có checkpoint hoặc output thì exit `2`; chỉ chạy trên repo
   sạch.

### Bất biến

- Checkpoint chỉ tiến tại ranh giới commit; không bao giờ trỏ vào giữa một record.
- Fragment được publish trước khi checkpoint nhắc tới nó. Crash giữa chừng ⇒ fragment "mồ côi"
  bị quarantine và replay, không nhân đôi.
- `raw_fingerprint` là SHA-256 toàn file, nên raw bị sửa dù cùng kích thước vẫn bị phát hiện.

---

## 9. CLI và exit code

```powershell
# Từ thư mục gốc dự án
cargo run --release --manifest-path ingestion\scripts\parser\Cargo.toml -- --config config\repos.yaml
cargo run --release --manifest-path ingestion\scripts\parser\Cargo.toml -- --raw data\raw\sqlite_sqlite\history.raw --repo-id sqlite_sqlite
```

| Tham số | Mô tả |
|---|---|
| `--config PATH` | Mặc định `config/repos.yaml` |
| `--repo NAME` | Lọc theo tên trong config (lặp lại được) |
| `--raw PATH --repo-id ID` | Chế độ một file; `ID` chỉ chứa `[A-Za-z0-9._-]` |
| `--output-root`, `--checkpoint-root` | Ghi đè đường dẫn |
| `--resume` / `--no-resume` | Ghi đè `parser.resume_enabled` |
| `--compression` | `zstd` \| `snappy` \| `uncompressed` |
| `--compression-level` | 1..=22 cho zstd |

Chế độ nhiều repo dùng `raw_root/<repo_id>/history.raw`; một repo lỗi không chặn repo khác.
Exit code cuối cùng là mức cao nhất trong các repo: `0` thành công, `1` lỗi parse/IO/Parquet,
`2` cấu hình/CLI/checkpoint không khớp.

---

## 10. Cấu hình

Section `parser` trong `config/repos.yaml`:

| Khóa | Mặc định | Ý nghĩa |
|---|---|---|
| `raw_root` | `data/raw` | Gốc raw log |
| `output_root` | `data/parquet` | Gốc Parquet |
| `checkpoint_root` | `data/checkpoints` | Gốc checkpoint |
| `quarantine_root` | `data/quarantine` | Nơi chứa file lạ/bị bỏ |
| `read_buffer_bytes` | 4 MiB | Buffer đọc token |
| `target_fragment_bytes` | 128 MiB | Ngưỡng flush riêng của một partition theo bytes ước lượng |
| `max_rows_per_fragment` | 500 000 | Ngưỡng flush riêng của một partition theo số row |
| `max_buffered_bytes` | 4 GiB | Ngưỡng tổng buffer toàn cục (ưu tiên tốc độ; máy nhỏ hạ xuống 1 GiB) |
| `max_buffered_rows` | 20 000 000 | Ngưỡng tổng buffer theo số row |
| `compression` | `zstd` | Nén Parquet |
| `compression_level` | `3` | Chỉ áp dụng cho zstd |
| `schema_version` | `1` | Ghi vào checkpoint và cột `schema_version` |
| `resume_enabled` | `true` | Cho phép resume |

Đường dẫn tương đối resolve từ thư mục dự án — xác định bằng: nếu thư mục chứa file config tên
`config` thì gốc là thư mục cha của nó, ngược lại là thư mục chứa config. Cách này khớp với
`PROJECT_ROOT` bên Python.

---

## 11. Bộ nhớ và hiệu năng

- Không đọc toàn bộ raw: chỉ buffer đọc + token hiện tại + buffer row theo partition. Với cấu hình
  mặc định (`max_buffered_bytes` 4 GiB, `max_buffered_rows` 20M), parser ưu tiên giữ row trong RAM
  để mỗi partition chỉ ghi một fragment cho mỗi đợt, đổi lại RSS có thể lên vài GB trên repo lớn.
- `read_buffer_bytes` (4 MiB) giúp giảm syscall; không đổi độ phức tạp bộ nhớ.
- Khi tổng buffer vượt ngưỡng, parser flush các partition lớn nhất trước và dừng ở low-watermark
  50%, nên bộ nhớ được giải phóng dần mà không phải flush toàn bộ.
- **Không flush khi đổi partition.** Đây là thay đổi quan trọng: trước đây mỗi lần tuần thay đổi
  (trung bình vài commit) lại ghi 2 file Parquet và ghi lại toàn bộ checkpoint, khiến chi phí
  checkpoint là O(F²). Với buffer theo partition, cùng một tuần gom nhiều commit vào một fragment.
- Fingerprint SHA-256 đọc thêm một lượt raw theo chunk 1 MiB trước khi parse. Đây là chi phí có
  chủ đích để đảm bảo resume không dùng nhầm input; với repo rất lớn, thời gian khởi động resume
  tăng tuyến tính theo kích thước raw.
- Ghi Parquet dùng Arrow/Parquet 60.2 (arrow-rs), buffer theo fragment nên không tích lũy toàn bộ
  lịch sử.

---

## 12. Kiểm thử

```powershell
cargo test --manifest-path ingestion\scripts\parser\Cargo.toml
```

| File | Nội dung |
|---|---|
| `src/*` unit tests | `config` (default/validate), `paths` (repo_id, tuần, partition, escape), `checkpoint` (atomic roundtrip) |
| `tests/grammar.rs` | Fixture Git thật (root, multiline, rename thành xóa+thêm, merge first-parent, binary, empty commit, path space), LF gate, marker-like path, +07:00 → UTC, path Unicode và không UTF-8, token cụt, numstat hỏng |
| `tests/partitions.rs` | Tuần giao năm, thư mục partition, partition quay lại và đánh số part, partition bounce gộp đúng 1 fragment/tuần |
| `tests/buffering.rs` | Ép flush nhiều đợt: không tách commit, không trùng hash, resume với nhiều partition buffer |
| `tests/parquet_read.rs` | Đọc lại Parquet: schema/nullability, metadata, ZSTD, null semantics, timestamp UTC, số row |
| `tests/resume.rs` | Dừng giữa chừng rồi chạy tiếp không trùng, raw bị sửa ⇒ exit 2, quarantine file lạ, thiếu checkpoint khi đã có output, tắt resume |
| `tests/cli.rs` | Exit code và output của chế độ một file / nhiều repo, `--repo` lạ, `--repo-id` không hợp lệ |

Fixture trong `tests/common/mod.rs` tạo repo Git thật rồi chạy đúng argv hiện hành của extractor
(gồm `--diff-merges=first-parent`, `--no-renames`, `--no-mailmap`, `--encoding=UTF-8`), nên grammar
được kiểm chứng trên byte do Git sinh ra, không chỉ trên dữ liệu dựng tay.

---

## 13. Quy ước và giới hạn đã biết

- `NULL` ở `added_lines`/`deleted_lines` nghĩa là **binary**, không phải 0.
- `loc_after`, `is_bugfix`, `churn_type` cố ý để `NULL`; parser không suy diễn nghiệp vụ.
- **Author date rác là dữ liệu thật**, không phải lỗi parse: Linux có commit `09f2724a…`
  (`2030-08-14T15:56:40+08:00`), `12ca45fe…` (`2037-04-25T10:08:26+02:00`) và `224426f1…`
  (`1970-01-01T01:00:01+01:00`, rơi vào `year=1969` vì thứ Hai của tuần là 1969-12-29). Parser
  giữ nguyên và không lọc outlier.
- Fragment `file_changes` chỉ xuất hiện khi partition có ít nhất một thay đổi file; partition chỉ
  toàn empty commit sẽ chỉ có `commits`.
- Nâng cấp `churn-parser` làm `parser_version` đổi ⇒ checkpoint cũ bị từ chối (exit 2); cần chạy
  lại từ đầu hoặc tăng `checkpoint_root` mới. Đây là lựa chọn an toàn vì format/ngữ nghĩa có thể
  thay đổi giữa các phiên bản.
- Spark 4 đọc timestamp UTC trong Parquet thành `TIMESTAMP_LTZ`; instant vẫn đúng, nhưng PySpark
  có thể hiển thị theo timezone JVM. Khi kiểm tra bằng Python nên so sánh qua SQL với session
  timezone UTC hoặc dùng epoch.
- Trên Windows, path không phải UTF-8 khó tạo bằng filesystem thật; trường hợp này được kiểm thử
  bằng raw bytes dựng tay.

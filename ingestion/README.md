# Ingestion — Git Mirror

Module quản lý mirror Git cho 10 repository được khai báo trong `config/repos.yaml`.

Module này chỉ chịu trách nhiệm **clone/fetch repository dưới dạng bare mirror**. Hiện tại không parse commit, không dùng PyDriller, không gửi Kafka và không tính Code Churn/Entropy.

## 1. Chức năng

- Đọc và kiểm tra cấu hình `config/repos.yaml`.
- Chỉ xử lý repository có `enabled: true`.
- Clone lần đầu bằng `git clone --mirror`.
- Cập nhật mirror đã tồn tại bằng fetch theo mirror refspec `+refs/*:refs/*`.
- Không clone lại repository đã tồn tại hợp lệ.
- Không tạo working tree; mọi repository đều là bare repository.
- Không tự động xóa thư mục có dữ liệu không hợp lệ.
- Xử lý lỗi riêng từng repository và tổng kết kết quả cuối chương trình.

## 2. Cấu trúc

```text
github_analyst/
├── config/
│   └── repos.yaml
├── data/
│   ├── .gitignore          # bỏ qua toàn bộ data/
│   └── repos/              # nơi lưu bare mirror
│       ├── linux/
│       ├── firefox/
│       └── ...
└── ingestion/
    ├── clone_repos.py
    ├── requirements.txt
    ├── README.md
    └── .venv/              # không commit
```

## 3. Yêu cầu

- Python 3.10 trở lên.
- Git có trong `PATH`.
- Kết nối tới GitHub.
- Dung lượng trống đủ lớn: 10 repository hiện tại ước tính **~40 GB** (đã pack). Riêng `ClickHouse` ~14.9 GB, `linux` ~6.2 GB, `firefox` ~5.4 GB, `llvm-project` ~4.3 GB.

> Lưu ý: thư mục `data/` đã được ignore trong Git, nên mirror không bị commit lên repository của dự án.

## 4. Cài đặt

Từ thư mục gốc dự án:

```powershell
python -m venv ingestion/.venv
.\ingestion\.venv\Scripts\python.exe -m pip install -r .\ingestion\requirements.txt
```

Dependency hiện tại:

```text
PyYAML==6.0.3
```

## 5. Cấu hình `config/repos.yaml`

Mỗi repository gồm các trường:

| Trường | Bắt buộc | Mô tả |
|---|---|---|
| `name` | Có | Tên duy nhất của repository, dùng trong log/tổng kết |
| `clone_url` | Có | URL clone Git (HTTPS, SSH hoặc `file:///...`) |
| `local_path` | Có | Đường dẫn lưu mirror; phải nằm trong `data/repos` |
| `enabled` | Có | `true` để đồng bộ, `false` để bỏ qua |
| `description` | Không | Mô tả ngắn |

Quy tắc kiểm tra:

- `repositories` phải là danh sách không rỗng.
- `name`, `clone_url`, `local_path` phải là chuỗi không rỗng.
- `enabled` phải là `true`/`false` thật sự (không dùng chuỗi `"yes"`).
- `name` và `local_path` không được trùng nhau.
- `local_path` tương đối được tính từ thư mục gốc dự án.
- Đường dẫn sau khi resolve phải nằm trong `data/repos`.

Ví dụ:

```yaml
repositories:
  - name: linux
    clone_url: https://github.com/torvalds/linux.git
    local_path: data/repos/linux
    enabled: true
    description: Linux kernel - operating system kernel
```

Danh sách hiện tại:

| Name | GitHub repository | Local path |
|---|---|---|
| `linux` | `torvalds/linux` | `data/repos/linux` |
| `firefox` | `mozilla-firefox/firefox` | `data/repos/firefox` |
| `llvm-project` | `llvm/llvm-project` | `data/repos/llvm-project` |
| `tensorflow` | `tensorflow/tensorflow` | `data/repos/tensorflow` |
| `godot` | `godotengine/godot` | `data/repos/godot` |
| `kubernetes` | `kubernetes/kubernetes` | `data/repos/kubernetes` |
| `postgres` | `postgres/postgres` | `data/repos/postgres` |
| `node` | `nodejs/node` | `data/repos/node` |
| `vscode` | `microsoft/vscode` | `data/repos/vscode` |
| `ClickHouse` | `ClickHouse/ClickHouse` | `data/repos/ClickHouse` |

## 6. Cách chạy

Chạy với cấu hình mặc định:

```powershell
.\ingestion\.venv\Scripts\python.exe .\ingestion\clone_repos.py
```

Hoặc chỉ định file cấu hình khác:

```powershell
.\ingestion\.venv\Scripts\python.exe .\ingestion\clone_repos.py --config .\config\repos.yaml
```

Có thể chạy trực tiếp bằng Python hệ thống nếu đã cài PyYAML:

```powershell
python ingestion/clone_repos.py
```

## 7. Cơ chế hoạt động

Với mỗi repository `enabled: true`:

1. Nếu `local_path` chưa tồn tại hoặc là thư mục rỗng:
   ```bash
   git clone --mirror <clone_url> <local_path>
   ```
2. Nếu `local_path` đã là bare repository:
   ```bash
   git fetch --prune origin +refs/*:refs/*
   ```
3. Nếu `local_path` tồn tại, có dữ liệu nhưng không phải bare repository:
   - báo lỗi;
   - giữ nguyên dữ liệu;
   - không tự động xóa.
4. Nếu clone/fetch lỗi:
   - ghi nhận lỗi của repository đó;
   - tiếp tục xử lý các repository còn lại.

Kiểm tra bare repository được thực hiện bằng Git:

```bash
git --git-dir=<local_path> rev-parse --is-bare-repository
```

Kết quả phải là `true`. Module không dựa vào việc kiểm tra thư mục `.git`.

## 8. Output mẫu

```text
Đồng bộ 2 repository đang bật (1 repository disabled sẽ bỏ qua) vào D:\...\data\repos

[linux] https://github.com/torvalds/linux.git
  $ git clone --mirror https://github.com/torvalds/linux.git D:\...\data\repos\linux
Cloning into bare repository 'D:\...\data\repos\linux'...
  -> cloned: D:\...\data\repos\linux

[firefox] https://github.com/mozilla-firefox/firefox.git
  $ git fetch --prune origin +refs/*:refs/*
  -> fetched: D:\...\data\repos\firefox

===== TỔNG KẾT =====
Enabled: 2 | Disabled (bỏ qua): 1
Clone thành công: 1
Fetch thành công: 1
Thất bại: 0
  Clone: linux
  Fetch: firefox
```

## 9. Exit code

| Exit code | Ý nghĩa |
|---|---|
| `0` | Tất cả repository enabled xử lý thành công, hoặc không có repo enabled |
| `1` | Có ít nhất một repository clone/fetch/kiểm tra thất bại |
| `2` | Cấu hình không hợp lệ hoặc không đọc được file cấu hình |

## 10. Kiểm tra sau khi chạy

Kiểm tra tất cả repository là bare:

```powershell
Get-ChildItem data/repos -Directory | ForEach-Object {
    $result = git -C $_.FullName rev-parse --is-bare-repository
    "{0,-14} {1}" -f $_.Name, $result
}
```

Kỳ vọng: mọi dòng đều là `true`.

Kiểm tra không có working tree:

```powershell
Get-ChildItem data/repos -Directory | ForEach-Object {
    "{0,-14} .git={1}" -f $_.Name, (Test-Path (Join-Path $_.FullName ".git"))
}
```

Kỳ vọng: mọi dòng đều là `.git=False`.

Kiểm tra dung lượng:

```powershell
$size = (Get-ChildItem data/repos -Recurse -File | Measure-Object Length -Sum).Sum
"{0:N2} GB" -f ($size / 1GB)
```

Kiểm tra cập nhật mirror (chạy lại script):

```powershell
.\ingestion\.venv\Scripts\python.exe .\ingestion\clone_repos.py
```

Kỳ vọng: các repository đã tồn tại được báo `fetched`, không bị clone lại.

Kiểm tra repository disabled: đặt `enabled: false`, chạy script và xác nhận repository đó không được tạo/cập nhật.

## 11. Xử lý lỗi thường gặp

### `đã tồn tại nhưng không phải bare Git repository`

Thư mục đích có dữ liệu nhưng không phải bare repository. Module cố ý không xóa. Cần kiểm tra thủ công:

```powershell
Get-ChildItem data/repos/<name> -Force
```

Sau khi chắc chắn dữ liệu không cần thiết, có thể tự xóa thư mục đó rồi chạy lại script.

### `git clone ... thất bại (exit code 128)`

Thường do URL sai, repository không tồn tại, mất mạng hoặc thiếu quyền truy cập. Kiểm tra nhanh:

```powershell
git ls-remote <clone_url> HEAD
```

### `No space left on device`

Không đủ dung lượng. 10 mirror hiện tại cần khoảng 40 GB. Có thể:
- giải phóng dung lượng;
- hoặc chuyển `data/repos` sang ổ đĩa còn trống và giữ đường dẫn bằng junction/symlink.

### Console Windows lỗi Unicode

Script đã tự cấu hình stdout/stderr sang UTF-8. Nếu terminal vẫn hiển thị sai tiếng Việt, chạy:

```powershell
chcp 65001
```

## 12. Phạm vi không thuộc module

- Parse commit hoặc lịch sử thay đổi file.
- PyDriller.
- Gửi dữ liệu vào Kafka.
- Tính Code Churn hoặc Entropy.
- Ghi/đọc ClickHouse.
- Spark hoặc các job xử lý.

Các phần trên thuộc các module tiếp theo trong pipeline.

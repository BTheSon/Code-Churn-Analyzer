# Backend API — Code Churn Analyzer

Ứng dụng FastAPI chỉ đọc dữ liệu phân tích từ ClickHouse theo hợp đồng đã chốt tại [docs/plans/frontend-api-contract.md](../docs/plans/frontend-api-contract.md).

## 1. Cài đặt môi trường

```powershell
python -m venv api/.venv
.\api\.venv\Scripts\python.exe -m pip install --upgrade pip
.\api\.venv\Scripts\python.exe -m pip install -r api/requirements.txt pytest httpx
```

## 2. Biến môi trường

| Biến | Mặc định | Mô tả |
|---|---|---|
| `CLICKHOUSE_HOST` | `localhost` | Địa chỉ ClickHouse HTTP |
| `CLICKHOUSE_HTTP_PORT` | `8123` | Cổng ClickHouse HTTP |
| `CLICKHOUSE_USER` | `default` | Tài khoản ClickHouse |
| `CLICKHOUSE_PASSWORD` | `""` | Mật khẩu ClickHouse |
| `CLICKHOUSE_DB` | `default` | Database chứa 5 bảng phân tích |
| `PIPELINE_STALE_AFTER_MINUTES` | `30` | Ngưỡng phút đánh dấu pipeline `stale` |
| `API_CORS_ORIGINS` | `http://localhost:5173,http://127.0.0.1:5173` | Origin được phép gọi CORS |
| `REPOS_CONFIG_PATH` | `config/repos.yaml` | Đường dẫn cấu hình repository |

## 3. Chạy API server

```powershell
.\api\.venv\Scripts\python.exe -m uvicorn api.app.main:app --reload --host 0.0.0.0 --port 8000
```

Tài liệu OpenAPI tự sinh tại `http://localhost:8000/docs` và `http://localhost:8000/openapi.json`.

## 4. Kiểm thử

Unit test (fake ClickHouse):

```powershell
.\api\.venv\Scripts\python.exe -m pytest tests/api/test_api_unit.py -v
```

Integration test trên ClickHouse 24.3 thật (cần Docker đang chạy):

```powershell
$env:CLICKHOUSE_INTEGRATION="1"; .\api\.venv\Scripts\python.exe -m pytest tests/api/test_api_integration.py -v
```

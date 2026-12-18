"""Ứng dụng FastAPI chỉ đọc cho Code Churn Analyzer."""

from __future__ import annotations

import os
from datetime import date, datetime, timedelta, timezone
from typing import Callable, TypeVar

import clickhouse_connect
from fastapi import FastAPI, HTTPException, Query
from fastapi.encoders import jsonable_encoder
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from .config import cors_origins, env_float, env_int, load_configured_repos
from .queries import (
    query_author_activity,
    query_repositories,
    query_risk_ranking,
    query_weekly_churn,
    query_weekly_commits,
    query_weekly_entropy,
    read_pipeline_state,
)
from .schemas import (
    AuthorActivityItem,
    DependencyHealth,
    FileRiskItem,
    HealthResponse,
    PipelineHealth,
    RecordCounts,
    RepositoryItem,
    WeeklyChurnItem,
    WeeklyCommitsItem,
    WeeklyEntropyItem,
)

SERVICE_NAME = "github-analyst-api"
SERVICE_VERSION = "0.1.0"

RECORD_TABLES = (
    "file_changes",
    "file_week_metrics",
    "file_week_risk",
    "repo_week_entropy",
    "daily_activity",
)

T = TypeVar("T")

app = FastAPI(
    title="Code Churn Analyzer API",
    description="API chỉ đọc cho hệ thống phân tích hoạt động và biến động mã nguồn.",
    version=SERVICE_VERSION,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=cors_origins(),
    allow_methods=["GET"],
    allow_headers=["*"],
)


def _clickhouse_client():
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=env_int("CLICKHOUSE_HTTP_PORT", 8123),
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.getenv("CLICKHOUSE_PASSWORD", ""),
        database=os.getenv("CLICKHOUSE_DB", "default"),
        connect_timeout=env_float("CLICKHOUSE_CONNECT_TIMEOUT", 5.0),
        send_receive_timeout=env_float("CLICKHOUSE_QUERY_TIMEOUT", 10.0),
    )


def _read_pipeline_state(client) -> tuple[RecordCounts, datetime | None]:
    return read_pipeline_state(client)


def _run_read_query(fn: Callable[[object], T]) -> T:
    try:
        client = _clickhouse_client()
    except Exception as exc:
        raise HTTPException(
            status_code=503,
            detail=f"Không thể kết nối ClickHouse: {type(exc).__name__}: {exc}",
        ) from exc

    try:
        return fn(client)
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(
            status_code=503,
            detail=f"Lỗi truy vấn ClickHouse: {type(exc).__name__}: {exc}",
        ) from exc
    finally:
        client.close()


def _validate_repo(repo: str) -> str:
    cleaned = repo.strip()
    if not cleaned:
        raise HTTPException(status_code=422, detail="Tham số repo không được để trống.")
    return cleaned


def _validate_week_range(from_week: date | None, to_week: date | None) -> None:
    if from_week is not None and to_week is not None and from_week > to_week:
        raise HTTPException(
            status_code=422,
            detail="Tham số from phải nhỏ hơn hoặc bằng to.",
        )


@app.get(
    "/health",
    response_model=HealthResponse,
    summary="Trạng thái API và pipeline",
    responses={
        503: {
            "model": HealthResponse,
            "description": "ClickHouse không khả dụng hoặc thiếu schema pipeline.",
        }
    },
)
def health() -> HealthResponse | JSONResponse:
    """Trả về trạng thái API kèm bằng chứng từ các bảng ClickHouse."""

    checked_at = datetime.now(timezone.utc)
    stale_after_minutes = env_int("PIPELINE_STALE_AFTER_MINUTES", 30)

    try:
        client = _clickhouse_client()
        try:
            counts, last_updated = _read_pipeline_state(client)
        finally:
            client.close()
    except Exception as exc:
        payload = HealthResponse(
            status="degraded",
            service=SERVICE_NAME,
            version=SERVICE_VERSION,
            checked_at=checked_at,
            pipeline=None,
            dependencies=[
                DependencyHealth(
                    name="clickhouse",
                    status="error",
                    detail=f"{type(exc).__name__}: {exc}",
                )
            ],
        )
        return JSONResponse(status_code=503, content=jsonable_encoder(payload))

    if counts.total == 0:
        pipeline_status = "no_data"
    elif last_updated is None:
        pipeline_status = "unknown"
    elif checked_at - last_updated <= timedelta(minutes=stale_after_minutes):
        pipeline_status = "healthy"
    else:
        pipeline_status = "stale"

    return HealthResponse(
        status="ok",
        service=SERVICE_NAME,
        version=SERVICE_VERSION,
        checked_at=checked_at,
        pipeline=PipelineHealth(
            status=pipeline_status,
            last_updated=last_updated,
            stale_after_minutes=stale_after_minutes,
            record_counts=counts,
        ),
        dependencies=[DependencyHealth(name="clickhouse", status="ok")],
    )


@app.get(
    "/repositories",
    response_model=list[RepositoryItem],
    summary="Danh sách repository theo dõi",
)
def get_repositories() -> list[RepositoryItem]:
    """Hợp nhất repository có dữ liệu trong ClickHouse với config/repos.yaml."""

    configured = load_configured_repos()
    return _run_read_query(lambda client: query_repositories(client, configured))


@app.get(
    "/entropy",
    response_model=list[WeeklyEntropyItem],
    summary="Chuỗi Entropy chuẩn hóa theo tuần",
)
def get_entropy(
    repo: str = Query(..., description="Định danh repo_id (owner_name)."),
    from_week: date | None = Query(default=None, alias="from", description="Tuần bắt đầu (YYYY-MM-DD)."),
    to_week: date | None = Query(default=None, alias="to", description="Tuần kết thúc (YYYY-MM-DD)."),
) -> list[WeeklyEntropyItem]:
    """Trả về chuỗi Entropy theo tuần của repository."""

    repo_id = _validate_repo(repo)
    _validate_week_range(from_week, to_week)
    return _run_read_query(lambda client: query_weekly_entropy(client, repo_id, from_week, to_week))


@app.get(
    "/risk-ranking",
    response_model=list[FileRiskItem],
    summary="Bảng xếp hạng rủi ro tệp theo tuần",
)
def get_risk_ranking(
    repo: str = Query(..., description="Định danh repo_id (owner_name)."),
    week: date = Query(..., description="Ngày thứ Hai của tuần cần xem (YYYY-MM-DD)."),
    limit: int = Query(default=100, ge=1, le=1000, description="Số dòng tối đa trả về."),
) -> list[FileRiskItem]:
    """Trả về danh sách tệp xếp theo risk_score giảm dần cho repo và tuần."""

    repo_id = _validate_repo(repo)
    return _run_read_query(lambda client: query_risk_ranking(client, repo_id, week, limit))


@app.get(
    "/churn-weekly",
    response_model=list[WeeklyChurnItem],
    summary="Tổng hợp Code Churn theo tuần",
)
def get_churn_weekly(
    repo: str = Query(..., description="Định danh repo_id (owner_name)."),
    from_week: date | None = Query(default=None, alias="from", description="Tuần bắt đầu (YYYY-MM-DD)."),
    to_week: date | None = Query(default=None, alias="to", description="Tuần kết thúc (YYYY-MM-DD)."),
) -> list[WeeklyChurnItem]:
    """Trả về số dòng thêm/xóa và tổng churn tuyệt đối theo tuần."""

    repo_id = _validate_repo(repo)
    _validate_week_range(from_week, to_week)
    return _run_read_query(lambda client: query_weekly_churn(client, repo_id, from_week, to_week))


@app.get(
    "/commits-weekly",
    response_model=list[WeeklyCommitsItem],
    summary="Hoạt động commit theo tuần",
)
def get_commits_weekly(
    repo: str = Query(..., description="Định danh repo_id (owner_name)."),
    from_week: date | None = Query(default=None, alias="from", description="Tuần bắt đầu (YYYY-MM-DD)."),
    to_week: date | None = Query(default=None, alias="to", description="Tuần kết thúc (YYYY-MM-DD)."),
) -> list[WeeklyCommitsItem]:
    """Trả về số commit duy nhất (và bugfix nếu có nhãn) theo tuần."""

    repo_id = _validate_repo(repo)
    _validate_week_range(from_week, to_week)
    return _run_read_query(lambda client: query_weekly_commits(client, repo_id, from_week, to_week))


@app.get(
    "/authors",
    response_model=list[AuthorActivityItem],
    summary="Top tác giả theo đóng góp",
)
def get_authors(
    repo: str = Query(..., description="Định danh repo_id (owner_name)."),
    from_week: date | None = Query(default=None, alias="from", description="Tuần bắt đầu (YYYY-MM-DD)."),
    to_week: date | None = Query(default=None, alias="to", description="Tuần kết thúc (YYYY-MM-DD)."),
    limit: int = Query(default=8, ge=1, le=200, description="Số tác giả tối đa trả về."),
) -> list[AuthorActivityItem]:
    """Trả về danh sách tác giả xếp theo số commit giảm dần (ẩn email)."""

    repo_id = _validate_repo(repo)
    _validate_week_range(from_week, to_week)
    return _run_read_query(lambda client: query_author_activity(client, repo_id, from_week, to_week, limit))

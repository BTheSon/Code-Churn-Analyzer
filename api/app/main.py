"""FastAPI application for the Code Churn Analyzer.

ANT-03 only exposes the service health endpoint. The endpoint reports the
pipeline state stored in ClickHouse; it does not fabricate pipeline data.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from typing import Literal

import clickhouse_connect
from fastapi import FastAPI
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

SERVICE_NAME = "github-analyst-api"
SERVICE_VERSION = "0.1.0"

RECORD_TABLES = (
    "file_changes",
    "file_week_metrics",
    "file_week_risk",
    "repo_week_entropy",
    "daily_activity",
)


class DependencyHealth(BaseModel):
    """Result of a direct dependency check."""

    name: str = Field(description="Dependency that was checked.")
    status: Literal["ok", "error"] = Field(
        description="Whether the dependency is currently usable."
    )
    detail: str | None = Field(
        default=None,
        description="Error detail when the dependency check fails.",
    )


class RecordCounts(BaseModel):
    """Number of rows currently stored in each pipeline table."""

    file_changes: int = Field(ge=0)
    file_week_metrics: int = Field(ge=0)
    file_week_risk: int = Field(ge=0)
    repo_week_entropy: int = Field(ge=0)
    daily_activity: int = Field(ge=0)
    total: int = Field(ge=0)


class PipelineHealth(BaseModel):
    """Evidence-based state of the data pipeline."""

    status: Literal["healthy", "stale", "no_data", "unknown"] = Field(
        description=(
            "healthy: recent data exists; stale: data exists but its last "
            "update exceeds the threshold; no_data: all pipeline tables are "
            "empty; unknown: data exists but no update timestamp is available."
        )
    )
    last_updated: datetime | None = Field(
        default=None,
        description="Most recent updated_at value across timestamped tables.",
    )
    stale_after_minutes: int = Field(
        ge=1,
        description="Age after which existing pipeline data is considered stale.",
    )
    record_counts: RecordCounts


class HealthResponse(BaseModel):
    """Response body for GET /health."""

    status: Literal["ok", "degraded"] = Field(
        description="Service health. Degraded means a required dependency failed."
    )
    service: str
    version: str
    checked_at: datetime
    pipeline: PipelineHealth | None = Field(
        default=None,
        description="Pipeline evidence. Null when ClickHouse cannot be queried.",
    )
    dependencies: list[DependencyHealth]


app = FastAPI(
    title="Code Churn Analyzer API",
    description="Read-only API for Code Churn Analyzer pipeline data.",
    version=SERVICE_VERSION,
)


def _env_int(name: str, default: int, minimum: int = 1) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default

    try:
        value = int(raw)
    except ValueError as exc:
        raise RuntimeError(f"{name} must be an integer, got {raw!r}") from exc

    if value < minimum:
        raise RuntimeError(f"{name} must be >= {minimum}, got {value}")
    return value


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default

    try:
        return float(raw)
    except ValueError as exc:
        raise RuntimeError(f"{name} must be a number, got {raw!r}") from exc


def _clickhouse_client():
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=_env_int("CLICKHOUSE_HTTP_PORT", 8123),
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.getenv("CLICKHOUSE_PASSWORD", ""),
        database=os.getenv("CLICKHOUSE_DB", "default"),
        connect_timeout=_env_float("CLICKHOUSE_CONNECT_TIMEOUT", 5.0),
        send_receive_timeout=_env_float("CLICKHOUSE_QUERY_TIMEOUT", 10.0),
    )


def _read_pipeline_state(client) -> tuple[RecordCounts, datetime | None]:
    """Read counts and the latest update timestamp from existing tables.

    A failure here means the schema is missing or ClickHouse is not usable;
    callers must report that failure instead of returning a healthy pipeline.
    """

    query = """
        SELECT
            (SELECT count() FROM file_changes) AS file_changes_count,
            (SELECT max(updated_at) FROM file_changes) AS file_changes_updated_at,
            (SELECT count() FROM file_week_metrics) AS file_week_metrics_count,
            (SELECT max(updated_at) FROM file_week_metrics) AS file_week_metrics_updated_at,
            (SELECT count() FROM file_week_risk) AS file_week_risk_count,
            (SELECT max(updated_at) FROM file_week_risk) AS file_week_risk_updated_at,
            (SELECT count() FROM repo_week_entropy) AS repo_week_entropy_count,
            (SELECT max(updated_at) FROM repo_week_entropy) AS repo_week_entropy_updated_at,
            (SELECT count() FROM daily_activity) AS daily_activity_count
    """

    row = client.query(query).first_row
    counts = RecordCounts(
        file_changes=int(row[0]),
        file_week_metrics=int(row[2]),
        file_week_risk=int(row[4]),
        repo_week_entropy=int(row[6]),
        daily_activity=int(row[8]),
        total=sum(int(row[index]) for index in (0, 2, 4, 6, 8)),
    )

    timestamps: list[datetime] = []
    for count, raw_timestamp in (
        (counts.file_changes, row[1]),
        (counts.file_week_metrics, row[3]),
        (counts.file_week_risk, row[5]),
        (counts.repo_week_entropy, row[7]),
    ):
        if count == 0 or not isinstance(raw_timestamp, datetime):
            continue
        if raw_timestamp.tzinfo is None:
            raw_timestamp = raw_timestamp.replace(tzinfo=timezone.utc)
        timestamps.append(raw_timestamp.astimezone(timezone.utc))

    return counts, max(timestamps) if timestamps else None


@app.get(
    "/health",
    response_model=HealthResponse,
    summary="Report API and pipeline health",
    responses={
        503: {
            "model": HealthResponse,
            "description": "ClickHouse is unavailable or the pipeline schema is missing.",
        }
    },
)
def health() -> HealthResponse | JSONResponse:
    """Return service health together with evidence from ClickHouse.

    HTTP 200 is returned only when the API can query the expected ClickHouse
    tables. Pipeline data may still be empty or stale, in which case
    ``pipeline.status`` reports ``no_data`` or ``stale``.
    """

    checked_at = datetime.now(timezone.utc)
    stale_after_minutes = _env_int("PIPELINE_STALE_AFTER_MINUTES", 30)

    try:
        client = _clickhouse_client()
        try:
            counts, last_updated = _read_pipeline_state(client)
        finally:
            client.close()
    except Exception as exc:  # dependency failures must be reported, not raised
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

"""Lược đồ Pydantic cho các endpoint chỉ đọc của Code Churn Analyzer API."""

from __future__ import annotations

from datetime import date, datetime
from typing import Literal

from pydantic import BaseModel, Field


class DependencyHealth(BaseModel):
    """Kết quả kiểm tra trực tiếp một dịch vụ phụ thuộc."""

    name: str = Field(description="Tên thành phần phụ thuộc được kiểm tra.")
    status: Literal["ok", "error"] = Field(
        description="Trạng thái khả dụng hiện tại của thành phần phụ thuộc."
    )
    detail: str | None = Field(
        default=None,
        description="Chi tiết lỗi khi kiểm tra thất bại.",
    )


class RecordCounts(BaseModel):
    """Số lượng bản ghi hiện có trong các bảng phân tích của pipeline."""

    file_changes: int = Field(ge=0)
    file_week_metrics: int = Field(ge=0)
    file_week_risk: int = Field(ge=0)
    repo_week_entropy: int = Field(ge=0)
    daily_activity: int = Field(ge=0)
    total: int = Field(ge=0)


class PipelineHealth(BaseModel):
    """Trạng thái dữ liệu thực tế của pipeline trong ClickHouse."""

    status: Literal["healthy", "stale", "no_data", "unknown"] = Field(
        description=(
            "healthy: có dữ liệu mới; stale: dữ liệu quá ngưỡng cập nhật; "
            "no_data: toàn bộ bảng trống; unknown: có dữ liệu nhưng không có mốc cập nhật."
        )
    )
    last_updated: datetime | None = Field(
        default=None,
        description="Giá trị updated_at mới nhất trên các bảng có timestamp.",
    )
    stale_after_minutes: int = Field(
        ge=1,
        description="Ngưỡng số phút sau đó dữ liệu được coi là cũ (stale).",
    )
    record_counts: RecordCounts


class HealthResponse(BaseModel):
    """Body phản hồi của GET /health."""

    status: Literal["ok", "degraded"] = Field(
        description="Trạng thái dịch vụ; degraded khi thành phần phụ thuộc lỗi."
    )
    service: str
    version: str
    checked_at: datetime
    pipeline: PipelineHealth | None = Field(
        default=None,
        description="Bằng chứng trạng thái pipeline; null khi không truy vấn được ClickHouse.",
    )
    dependencies: list[DependencyHealth]


class RepositoryItem(BaseModel):
    """Thông tin một repository theo dõi trên GET /repositories."""

    repo_id: str
    display_name: str
    clone_url: str
    description: str
    enabled: bool
    earliest_week: date | None = None
    latest_week: date | None = None


class WeeklyEntropyItem(BaseModel):
    """Chuỗi Entropy chuẩn hóa theo tuần của một repository."""

    repo: str
    week_start: date
    n_files: int = Field(ge=0)
    total_churn: float = Field(ge=0.0)
    entropy_raw: float | None = None
    entropy_norm: float | None = None


class FileRiskItem(BaseModel):
    """Một dòng trong bảng xếp hạng rủi ro tệp theo tuần."""

    repo: str
    week_start: date
    file_path: str
    risk_score: float
    churn_rel: float | None = None
    churn_abs: float | None = None
    churn_count: int | None = None
    n_authors: int | None = None
    entropy_contrib: float | None = None
    model_version: str


class WeeklyChurnItem(BaseModel):
    """Tổng hợp Code Churn (dòng thêm/xóa) theo tuần."""

    week_start: date
    added: int = Field(ge=0)
    deleted: int = Field(ge=0)
    churn_abs: int = Field(ge=0)


class WeeklyCommitsItem(BaseModel):
    """Số lượng commit (và bugfix nếu đã gắn nhãn) theo tuần."""

    week_start: date
    commits: int = Field(ge=0)
    bugfix_commits: int | None = None


class AuthorActivityItem(BaseModel):
    """Tổng hợp hoạt động đóng góp theo tác giả (ẩn email)."""

    author_id: str
    author_name: str
    commits: int = Field(ge=0)
    added: int = Field(ge=0)
    deleted: int = Field(ge=0)

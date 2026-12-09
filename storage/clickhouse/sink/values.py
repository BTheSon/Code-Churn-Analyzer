"""Chuẩn hóa giá trị, scope và serialize cho sink.

Không phụ thuộc pyspark: DataFrame của Spark được chấp nhận qua giao thức
``toLocalIterator``/``collect`` nếu caller truyền vào.
"""

from __future__ import annotations

import hashlib
import json
import math
from datetime import date, datetime, time, timezone
from typing import Any, Iterable, Mapping, Sequence

from .errors import ValidationError
from .tables import ColumnSpec, TableSpec


# ---------------------------------------------------------------------------
# Đọc dữ liệu đầu vào
# ---------------------------------------------------------------------------
def materialize_rows(data: Any) -> list[Mapping[str, Any]]:
    """Chuyển DataFrame/iterable/Row thành list dict.

    Không import pyspark; chỉ dùng giao thức phổ biến của Spark Row.
    """

    if data is None:
        return []
    if isinstance(data, Mapping):
        return [dict(data)]
    if isinstance(data, (str, bytes)):
        raise ValidationError("Dữ liệu phải là iterable các dict/row, không phải chuỗi")

    if hasattr(data, "toLocalIterator"):
        return [_as_dict(row) for row in data.toLocalIterator()]
    if hasattr(data, "collect"):
        return [_as_dict(row) for row in data.collect()]
    if isinstance(data, Iterable):
        return [_as_dict(row) for row in data]
    raise ValidationError(f"Không hỗ trợ kiểu dữ liệu đầu vào: {type(data)!r}")


def _as_dict(row: Any) -> Mapping[str, Any]:
    if isinstance(row, Mapping):
        return dict(row)
    if hasattr(row, "asDict"):
        return dict(row.asDict(recursive=True))
    raise ValidationError(f"Mỗi hàng phải là Mapping hoặc Spark Row, nhận {type(row)!r}")


# ---------------------------------------------------------------------------
# Thời gian
# ---------------------------------------------------------------------------
def parse_date(value: Any) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    try:
        return date.fromisoformat(text[:10])
    except ValueError as exc:
        raise ValidationError(f"Giá trị ngày không hợp lệ: {value!r}") from exc


def parse_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        moment = value
    else:
        text = str(value).strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            moment = datetime.fromisoformat(text)
        except ValueError as exc:
            try:
                day = date.fromisoformat(text[:10])
            except ValueError:
                raise ValidationError(f"Giá trị thời gian không hợp lệ: {value!r}") from exc
            moment = datetime.combine(day, time.min)
    if moment.tzinfo is not None:
        moment = moment.astimezone(timezone.utc).replace(tzinfo=None)
    return moment


def format_datetime(value: Any, millis: bool = True) -> str:
    moment = parse_datetime(value)
    if millis:
        return moment.strftime("%Y-%m-%d %H:%M:%S.%f")[:23]
    return moment.strftime("%Y-%m-%d %H:%M:%S")


def month_key(value: Any) -> str:
    """Trả về khóa partition dạng YYYYMM."""

    if isinstance(value, datetime):
        return f"{value.year:04d}{value.month:02d}"
    if isinstance(value, date):
        return f"{value.year:04d}{value.month:02d}"
    digits = str(value).strip().replace("-", "")
    if len(digits) >= 6 and digits[:6].isdigit():
        return digits[:6]
    raise ValidationError(f"Không suy ra được tháng từ: {value!r}")


# ---------------------------------------------------------------------------
# Chuyển đổi và kiểm tra từng cột
# ---------------------------------------------------------------------------
def convert_value(column: ColumnSpec, value: Any) -> Any:
    kind = column.kind
    if kind == "string":
        text = value if isinstance(value, str) else str(value)
        if not column.allow_empty and not text.strip():
            raise ValidationError(f"Cột {column.name} không được rỗng")
        return text
    if kind == "date":
        return parse_date(value).isoformat()
    if kind == "week":
        day = parse_date(value)
        if day.weekday() != 0:
            raise ValidationError(f"Cột {column.name} phải là thứ Hai, nhận {day.isoformat()}")
        return day.isoformat()
    if kind == "datetime":
        return format_datetime(value, millis=False)
    if kind == "datetime64":
        return format_datetime(value, millis=True)
    if kind == "bool":
        if isinstance(value, str):
            lowered = value.strip().lower()
            if lowered in ("true", "1", "yes"):
                return True
            if lowered in ("false", "0", "no", ""):
                return False
            raise ValidationError(f"Giá trị bool không hợp lệ: {value!r}")
        return bool(value)
    if kind in ("uint", "int"):
        if isinstance(value, bool):
            number = int(value)
        elif isinstance(value, float):
            if not value.is_integer():
                raise ValidationError(f"Cột {column.name} phải là số nguyên, nhận {value!r}")
            number = int(value)
        else:
            try:
                number = int(str(value).strip())
            except (TypeError, ValueError) as exc:
                raise ValidationError(f"Cột {column.name} phải là số nguyên, nhận {value!r}") from exc
        if kind == "uint" and number < 0:
            raise ValidationError(f"Cột {column.name} phải >= 0, nhận {number}")
        return number
    if kind == "float":
        try:
            number = float(value)
        except (TypeError, ValueError) as exc:
            raise ValidationError(f"Cột {column.name} phải là số, nhận {value!r}") from exc
        if math.isnan(number) or math.isinf(number):
            raise ValidationError(f"Cột {column.name} không nhận NaN/Infinity")
        if column.min_value is not None and number < column.min_value:
            raise ValidationError(f"Cột {column.name} phải >= {column.min_value}, nhận {number}")
        if column.max_value is not None and number > column.max_value:
            raise ValidationError(f"Cột {column.name} phải <= {column.max_value}, nhận {number}")
        return number
    raise ValidationError(f"Kiểu cột chưa hỗ trợ: {kind} ({column.name})")


def normalize_rows(spec: TableSpec, data: Any) -> list[dict[str, Any]]:
    """Project chỉ các cột của bảng đích, kiểm tra kiểu và khóa trùng."""

    raw_rows = materialize_rows(data)
    normalized: list[dict[str, Any]] = []
    seen: set[tuple[Any, ...]] = set()

    for index, row in enumerate(raw_rows):
        out: dict[str, Any] = {}
        for column in spec.columns:
            if column.name in row:
                value = row[column.name]
            else:
                value = None
            if value is None:
                if column.required and not column.nullable:
                    raise ValidationError(
                        f"Thiếu cột bắt buộc {column.name} cho bảng {spec.name} (hàng {index})"
                    )
                out[column.name] = column.default
                continue
            out[column.name] = convert_value(column, value)

        key = tuple(out[name] for name in spec.key)
        if key in seen:
            raise ValidationError(f"Khóa trùng trong batch cho {spec.name}: {key}")
        seen.add(key)
        normalized.append(out)

    return normalized


# ---------------------------------------------------------------------------
# Scope
# ---------------------------------------------------------------------------
def canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)


def scope_hash(scope: Mapping[str, Any]) -> str:
    return hashlib.sha256(canonical_json(scope).encode("utf-8")).hexdigest()


def normalize_scope(spec: TableSpec, scope: Any) -> dict[str, Any]:
    if not isinstance(scope, Mapping):
        raise ValidationError("scope phải là dict với months/weeks/commits")

    if "months" in scope:
        months = sorted({month_key(item) for item in scope["months"]})
        if not months:
            raise ValidationError("scope.months không được rỗng")
        return {"kind": "months", "months": months}

    if "weeks" in scope:
        pairs: set[tuple[str, str]] = set()
        for item in scope["weeks"]:
            if isinstance(item, Mapping):
                repo = item.get("repo")
                week = item.get("week_start")
            else:
                repo, week = item
            day = parse_date(week)
            if day.weekday() != 0:
                raise ValidationError(f"scope week_start phải là thứ Hai, nhận {day.isoformat()}")
            pairs.add((str(repo), day.isoformat()))
        if not pairs:
            raise ValidationError("scope.weeks không được rỗng")
        return {
            "kind": "weeks",
            "weeks": [{"repo": repo, "week_start": week} for repo, week in sorted(pairs)],
        }

    if "commits" in scope:
        pairs: set[tuple[str, str]] = set()
        for item in scope["commits"]:
            if isinstance(item, Mapping):
                pair = (str(item.get("repo")), str(item.get("commit_hash")))
            else:
                repo, commit_hash = item
                pair = (str(repo), str(commit_hash))
            pairs.add(pair)
        if not pairs:
            raise ValidationError("scope.commits không được rỗng")
        return {
            "kind": "commits",
            "commits": [{"repo": repo, "commit_hash": h} for repo, h in sorted(pairs)],
        }

    raise ValidationError("scope cần một trong: months, weeks, commits")


def allowed_scope_kind(spec: TableSpec) -> tuple[str, ...]:
    if spec.name == "file_changes":
        return ("months", "commits")
    return ("weeks",)


def scope_months(
    spec: TableSpec, scope: Mapping[str, Any], rows: Sequence[Mapping[str, Any]] = ()
) -> list[str]:
    kind = scope.get("kind")
    if kind not in allowed_scope_kind(spec):
        raise ValidationError(
            f"scope kind {kind!r} không hợp lệ cho bảng {spec.name}; "
            f"chấp nhận {allowed_scope_kind(spec)}"
        )
    if kind == "months":
        return list(scope["months"])
    if kind == "weeks":
        return sorted({month_key(item["week_start"]) for item in scope["weeks"]})
    months = {
        month_key(row.get(spec.date_column))
        for row in rows
        if row.get(spec.date_column) is not None
    }
    if not months:
        raise ValidationError("scope.commits cần dữ liệu để suy ra tháng")
    return sorted(months)


def scope_exclusion_sql(spec: TableSpec, scope: Mapping[str, Any], month: str) -> str | None:
    """Điều kiện cho các hàng đã có *ngoài* scope trong một tháng.

    Trả về None khi batch là snapshot toàn bộ tháng (không giữ hàng cũ).
    """

    kind = scope["kind"]
    if kind == "months":
        return None
    if kind == "weeks":
        weeks = [
            item
            for item in scope["weeks"]
            if month_key(item["week_start"]) == month
        ]
        if not weeks:
            return "1"
        pairs = ", ".join(
            f"({sql_str(item['repo'])}, {sql_str(item['week_start'])})" for item in weeks
        )
        return f"(repo, toString(week_start)) NOT IN ({pairs})"
    commits = [
        item
        for item in scope["commits"]
    ]
    pairs = ", ".join(
        f"({sql_str(item['repo'])}, {sql_str(item['commit_hash'])})" for item in commits
    )
    return f"(repo, commit_hash) NOT IN ({pairs})"


# ---------------------------------------------------------------------------
# SQL literal
# ---------------------------------------------------------------------------
def sql_str(value: Any) -> str:
    text = "" if value is None else str(value)
    return "'" + text.replace("\\", "\\\\").replace("'", "''") + "'"


def sql_datetime64(value: Any) -> str:
    return sql_str(format_datetime(value, millis=True))
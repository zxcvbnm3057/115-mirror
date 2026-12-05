"""UTC time helpers.

All persisted times are UTC Unix nanoseconds as required by the schema.
"""

from __future__ import annotations

import datetime as _dt
import time

UTC = _dt.UTC


def utc_now_ns() -> int:
    return time.time_ns()


def utc_now() -> _dt.datetime:
    return _dt.datetime.now(tz=UTC)


def ns_to_datetime(value: int | None) -> _dt.datetime | None:
    if value is None:
        return None
    return _dt.datetime.fromtimestamp(value / 1_000_000_000, tz=UTC)


def ns_to_iso(value: int | None) -> str | None:
    dt = ns_to_datetime(value)
    return dt.isoformat() if dt else None


def datetime_to_ns(value: _dt.datetime) -> int:
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return int(value.timestamp() * 1_000_000_000)


def utc_stamp(value: _dt.datetime | None = None) -> str:
    dt = (value or utc_now()).astimezone(UTC)
    return dt.strftime("%Y%m%dT%H%M%SZ")


def format_duration(seconds: float | None) -> str:
    if seconds is None:
        return "-"
    seconds = max(0.0, float(seconds))
    if seconds < 60:
        return f"{seconds:.0f}s"
    minutes, sec = divmod(int(seconds), 60)
    if minutes < 60:
        return f"{minutes}m{sec:02d}s"
    hours, minutes = divmod(minutes, 60)
    if hours < 24:
        return f"{hours}h{minutes:02d}m"
    days, hours = divmod(hours, 24)
    return f"{days}d{hours:02d}h"

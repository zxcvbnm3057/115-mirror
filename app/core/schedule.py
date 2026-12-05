"""Cron parsing for UTC or fixed-offset schedules (no regional time zones).

Five fields: minute hour day-of-month month day-of-week.  ``?`` is accepted as
``*`` for DOM/DOW.  Standard cron DOM/DOW OR semantics apply when both fields
are restricted.  The parser is deliberately small and strict; it rejects
names, seconds, ``L/W/#`` and regional DST rules.
"""

from __future__ import annotations

import calendar
import datetime as dt
from dataclasses import dataclass

from app.errors import ValidationError

_FIELDS = (
    ("minute", 0, 59),
    ("hour", 0, 23),
    ("day", 1, 31),
    ("month", 1, 12),
    ("weekday", 0, 7),
)


def _parse_value(token: str, minimum: int, maximum: int, name: str) -> int:
    try:
        value = int(token)
    except ValueError as exc:
        raise ValidationError(f"cron {name} value is invalid: {token!r}") from exc
    if not minimum <= value <= maximum:
        raise ValidationError(f"cron {name} value is out of range: {value}")
    return value


def _parse_field(text: str, minimum: int, maximum: int, name: str) -> set[int]:
    result: set[int] = set()
    for part in text.split(","):
        if not part:
            raise ValidationError(f"cron {name} field is empty")
        step = 1
        base = part
        if "/" in part:
            base, step_text = part.split("/", 1)
            try:
                step = int(step_text)
            except ValueError as exc:
                raise ValidationError(f"cron {name} step is invalid") from exc
            if step <= 0:
                raise ValidationError(f"cron {name} step must be positive")
        if base in ("*", "?"):
            start, end = minimum, maximum
        elif "-" in base:
            left, right = base.split("-", 1)
            start = _parse_value(left, minimum, maximum, name)
            end = _parse_value(right, minimum, maximum, name)
            if end < start:
                raise ValidationError(f"cron {name} range is reversed")
        else:
            start = end = _parse_value(base, minimum, maximum, name)
        for value in range(start, end + 1, step):
            result.add(value)
    if name == "weekday" and 7 in result:
        result.discard(7)
        result.add(0)
    return result


@dataclass(frozen=True, slots=True)
class CronSchedule:
    minute: frozenset[int]
    hour: frozenset[int]
    day: frozenset[int]
    month: frozenset[int]
    weekday: frozenset[int]
    dom_restricted: bool
    dow_restricted: bool

    @classmethod
    def parse(cls, expression: str) -> CronSchedule:
        parts = (expression or "").split()
        if len(parts) != 5:
            raise ValidationError("cron must have exactly 5 fields")
        minute = _parse_field(parts[0], 0, 59, "minute")
        hour = _parse_field(parts[1], 0, 23, "hour")
        day = _parse_field(parts[2], 1, 31, "day")
        month = _parse_field(parts[3], 1, 12, "month")
        weekday = _parse_field(parts[4], 0, 7, "weekday")
        return cls(
            minute=frozenset(minute),
            hour=frozenset(hour),
            day=frozenset(day),
            month=frozenset(month),
            weekday=frozenset(weekday),
            dom_restricted=parts[2] not in ("*", "?"),
            dow_restricted=parts[4] not in ("*", "?"),
        )

    def matches(self, local: dt.datetime) -> bool:
        dom = local.day in self.day
        dow = ((local.weekday() + 1) % 7) in self.weekday
        date_match = (
            dom or dow
            if self.dom_restricted and self.dow_restricted
            else dom and dow
        )
        return (
            local.minute in self.minute
            and local.hour in self.hour
            and local.month in self.month
            and date_match
        )


def next_occurrence(
    expression: str | CronSchedule,
    *,
    after_ns: int,
    utc_offset_minutes: int = 0,
    max_search_days: int = 366,
) -> int:
    """Return the next matching UTC Unix-nanosecond timestamp strictly after."""
    if not -720 <= int(utc_offset_minutes) <= 840:
        raise ValidationError("schedule UTC offset is out of range")
    schedule = expression if isinstance(expression, CronSchedule) else CronSchedule.parse(expression)
    after = dt.datetime.fromtimestamp(after_ns / 1_000_000_000, tz=dt.UTC)
    local = after + dt.timedelta(minutes=int(utc_offset_minutes))
    # Start at the next whole local minute.
    local = local.replace(second=0, microsecond=0) + dt.timedelta(minutes=1)
    for _ in range(max_search_days * 24 * 60):
        if schedule.matches(local):
            utc = local - dt.timedelta(minutes=int(utc_offset_minutes))
            utc = utc.replace(tzinfo=dt.UTC)
            return calendar.timegm(utc.utctimetuple()) * 1_000_000_000
        local += dt.timedelta(minutes=1)
    raise ValidationError("cron has no occurrence within one year")


def validate_cron(expression: str) -> None:
    if expression.strip():
        CronSchedule.parse(expression)

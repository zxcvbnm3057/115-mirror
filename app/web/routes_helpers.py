"""Small helpers shared by Web routes and tests."""

from __future__ import annotations

import secrets
from typing import Any

from fastapi import Request
from fastapi.responses import HTMLResponse

from app.errors import ValidationError

SIZE_UNITS: dict[str, int] = {
    "B": 1,
    "KiB": 1024,
    "MiB": 1024 ** 2,
    "GiB": 1024 ** 3,
}
DEFAULT_SIZE_UNIT = "MiB"


def parse_size_bytes(value: Any, unit: str, *, field: str) -> int:
    """Parse a UI size value in the selected unit and return bytes.

    Empty values return ``0`` so callers can keep their existing meaning
    (use the system default / leave the repository setting unchanged).
    """
    text = str(value or "").strip()
    if not text:
        return 0
    try:
        amount = int(text)
    except (TypeError, ValueError) as exc:
        raise ValidationError(f"{field} 必须是整数") from exc
    if amount < 0:
        raise ValidationError(f"{field} 不能为负数")
    factor = SIZE_UNITS.get(unit or DEFAULT_SIZE_UNIT)
    if factor is None:
        raise ValidationError(f"{field} 的单位无效")
    return amount * factor


def size_parts(value: int) -> tuple[int, str]:
    """Split bytes into the largest exact UI unit for prefill/hints."""
    if value <= 0:
        return 0, DEFAULT_SIZE_UNIT
    for unit in ("GiB", "MiB", "KiB"):
        factor = SIZE_UNITS[unit]
        if value % factor == 0:
            return value // factor, unit
    return value, "B"


def parse_int_or_default(value: Any, default: int, *, field: str) -> int:
    text = str(value or "").strip()
    if not text:
        return default
    try:
        return int(text)
    except (TypeError, ValueError) as exc:
        raise ValidationError(f"{field} 必须是整数") from exc


def parse_ratio(value: Any, default: float, *, field: str) -> float:
    text = str(value or "").strip()
    if not text:
        return default
    try:
        ratio = float(text)
    except (TypeError, ValueError) as exc:
        raise ValidationError(f"{field} 必须是数字") from exc
    if not 0.0 <= ratio < 1.0:
        raise ValidationError(f"{field} 必须在 [0, 1) 范围内")
    return ratio


def check_csrf(request: Request, supplied: str) -> None:
    expected = getattr(request.state, "csrf", "")
    if not supplied or not expected or not secrets.compare_digest(str(supplied), str(expected)):
        raise ValidationError("CSRF validation failed; reload the page and try again")


def client_ip(request: Request) -> str:
    return getattr(request.state, "client_ip", "") or (
        request.client.host if request.client else ""
    )


def safe_next(value: str | None) -> str:
    if not value:
        return "/"
    if not value.startswith("/") or value.startswith("//"):
        return "/"
    if "\\" in value or "\n" in value or "\r" in value:
        return "/"
    return value


def normalize_ui_path(value: str) -> bytes:
    text = (value or "/").strip()
    if not text.startswith("/"):
        text = "/" + text
    parts: list[str] = []
    for part in text.split("/"):
        if not part or part == ".":
            continue
        if part == "..":
            if parts:
                parts.pop()
            continue
        if "\x00" in part:
            raise ValidationError("path contains NUL")
        parts.append(part)
    return ("/" + "/".join(parts)).encode("utf-8", "surrogateescape")


def display_path_bytes(value: bytes) -> str:
    return value.decode("utf-8", "backslashreplace")


def page_context(request: Request, **extra: Any) -> dict[str, Any]:
    session = getattr(request.state, "session", None)
    return {
        "request": request,
        "session": session,
        "csrf_token": getattr(request.state, "csrf", ""),
        "flash_message": request.query_params.get("msg") or "",
        "flash_error": request.query_params.get("err") or "",
        "settings": getattr(request.state, "settings", None),
        "nav_path": request.url.path,
        **extra,
    }


def render(request: Request, name: str, **extra: Any) -> HTMLResponse:
    templates = request.app.state.templates
    return templates.TemplateResponse(
        request=request, name=name, context=page_context(request, **extra)
    )

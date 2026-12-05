"""Small helpers shared by Web routes and tests."""

from __future__ import annotations

import secrets
from typing import Any

from fastapi import Request
from fastapi.responses import HTMLResponse

from app.errors import ValidationError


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

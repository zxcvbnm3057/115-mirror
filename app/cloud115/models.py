"""Wire-model helpers for the 115 Open API."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from app.errors import ValidationError


def as_text(value: Any, *, default: str = "") -> str:
    if value is None:
        return default
    return str(value)


def as_int(value: Any, *, default: int = 0) -> int:
    if value is None or value == "":
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def as_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


def require_id(value: Any, name: str) -> str:
    text = as_text(value).strip()
    if not text or not all(ch.isdigit() for ch in text):
        raise ValidationError(f"{name} must be a decimal string")
    return text


def upload_target(folder_id: str) -> str:
    folder = require_id(folder_id, "folder_id")
    return f"U_1_{folder}"


def parse_upload_target(target: str) -> str:
    prefix = "U_1_"
    if not isinstance(target, str) or not target.startswith(prefix):
        raise ValidationError(f"invalid upload target: {target!r}")
    return require_id(target[len(prefix) :], "target folder id")


@dataclass(frozen=True, slots=True)
class CallbackData:
    callback: str = ""
    callback_var: str = ""

    @classmethod
    def from_payload(cls, payload: Any) -> CallbackData:
        if not isinstance(payload, dict):
            return cls()
        return cls(
            callback=as_text(payload.get("callback")),
            callback_var=as_text(payload.get("callback_var")),
        )

    def as_headers(self) -> dict[str, str]:
        headers: dict[str, str] = {}
        if self.callback:
            headers["x-oss-callback"] = self.callback
        if self.callback_var:
            headers["x-oss-callback-var"] = self.callback_var
        return headers

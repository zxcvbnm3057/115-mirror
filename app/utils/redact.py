"""Secret redaction helpers for logs, errors and API responses."""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from typing import Any

SENSITIVE_KEYS = {
    "access_token",
    "refresh_token",
    "app_secret",
    "client_secret",
    "Authorization",
    "authorization",
    "AccessKeySecret",
    "AccessKeyId",
    "SecurityToken",
    "password",
    "password_hash",
    "session",
    "session_token",
    "cookie",
    "sign_val",
    "callback_var",
    "callback",
    "pick_code",
    "dek",
    "kek",
}  # fmt: skip

_BEARER = re.compile(r"(Bearer\s+)[A-Za-z0-9._~+/=-]+", re.IGNORECASE)


def redact_text(value: str) -> str:
    return _BEARER.sub(r"\1***", value)


def redact(value: Any, *, keys: Iterable[str] = ()) -> Any:
    sensitive = SENSITIVE_KEYS | set(keys)
    if isinstance(value, Mapping):
        result: dict[Any, Any] = {}
        for key, item in value.items():
            if str(key) in sensitive or str(key).lower() in {k.lower() for k in sensitive}:
                result[key] = "***"
            else:
                result[key] = redact(item, keys=sensitive)
        return result
    if isinstance(value, (list, tuple)):
        return [redact(item, keys=sensitive) for item in value]
    if isinstance(value, str):
        return redact_text(value)
    return value

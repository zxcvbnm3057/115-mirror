"""Small async client for the NAS 115 Backup read-only monitor API."""

from __future__ import annotations

import json
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from aiohttp import ClientError, ClientSession, ClientTimeout

from .const import API_PATH, REQUEST_TIMEOUT


class MonitorApiError(Exception):
    """Base error raised when the monitor API cannot be queried."""


class MonitorAuthError(MonitorApiError):
    """The bearer token is missing or rejected."""


class MonitorDisabledError(MonitorApiError):
    """The server has not configured a monitor token."""


class MonitorUnavailableError(MonitorApiError):
    """The server cannot be reached or returned an unexpected response."""


def normalize_urlbase(value: str) -> str:
    """Normalize a host/port base URL and reject obviously invalid values."""
    raw = str(value or "").strip()
    if not raw:
        raise ValueError("urlbase is required")
    if any(character.isspace() for character in raw):
        raise ValueError("urlbase must not contain whitespace")
    if "://" not in raw:
        raw = f"http://{raw}"

    parts = urlsplit(raw)
    if parts.scheme not in {"http", "https"}:
        raise ValueError("urlbase must use http or https")
    if not parts.netloc:
        raise ValueError("urlbase must include a host")
    if parts.username or parts.password:
        raise ValueError("urlbase must not include credentials")
    if parts.query or parts.fragment:
        raise ValueError("urlbase must not include a query or fragment")
    try:
        _ = parts.port
    except ValueError as exc:
        raise ValueError("urlbase has an invalid port") from exc

    path = parts.path.rstrip("/")
    if path.endswith(API_PATH):
        path = path[: -len(API_PATH)].rstrip("/")
    return urlunsplit((parts.scheme, parts.netloc, path, "", ""))


def monitor_url(urlbase: str) -> str:
    """Return the aggregate monitor endpoint for a normalized base URL."""
    return f"{urlbase.rstrip('/')}{API_PATH}"


async def fetch_monitor(
    session: ClientSession,
    urlbase: str,
    token: str,
    *,
    timeout: float = REQUEST_TIMEOUT,
) -> dict[str, Any]:
    """Fetch and validate one monitor payload."""
    if not token:
        raise MonitorAuthError("monitor token is empty")

    url = monitor_url(urlbase)
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
    }
    try:
        async with session.get(
            url,
            headers=headers,
            timeout=ClientTimeout(total=timeout),
        ) as response:
            status = response.status
            body = await response.text()
    except TimeoutError as exc:
        raise MonitorUnavailableError(f"request to {urlbase} timed out") from exc
    except ClientError as exc:
        raise MonitorUnavailableError(f"cannot connect to {urlbase}: {exc}") from exc

    if status == 200:
        try:
            payload = json.loads(body)
        except (TypeError, ValueError) as exc:
            raise MonitorUnavailableError("monitor API returned invalid JSON") from exc
        if not isinstance(payload, dict):
            raise MonitorUnavailableError("monitor API returned an unexpected payload")
        return payload

    detail = _error_detail(body)
    if status in {401, 403}:
        raise MonitorAuthError(detail or f"HTTP {status} from monitor API")
    if status == 503:
        raise MonitorDisabledError(detail or "monitor API is disabled")
    suffix = f": {detail}" if detail else ""
    raise MonitorUnavailableError(f"HTTP {status} from {urlbase}{suffix}")


def _error_detail(body: str) -> str:
    """Extract a compact error message without leaking the whole response."""
    text = body.strip()
    if not text:
        return ""
    try:
        payload = json.loads(text)
    except ValueError:
        pass
    else:
        if isinstance(payload, dict):
            detail = payload.get("error") or payload.get("detail")
            if isinstance(detail, str):
                return detail[:300]
    return " ".join(text.split())[:300]

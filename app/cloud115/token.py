"""115 OAuth token storage and serialized refresh.

Security properties:

* access/refresh tokens are stored in one 0600 JSON file, replaced atomically;
* refresh is serialized in-process and across processes with a file lock;
* both rotated tokens are written as one atomic unit;
* terminal refresh failures are persisted so the UI can enter WAIT_AUTH and
  no further refresh requests are sent;
* tokens never appear in log messages or exception texts.
"""

from __future__ import annotations

import contextlib
import json
import logging
import secrets
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import httpx

from app.cloud115.scheduler import RetryPolicy, parse_retry_after
from app.config import Cloud115Settings
from app.errors import (
    AuthRequiredError,
    ConfigError,
    RateLimitedError,
    TransientUpstreamError,
    UpstreamError,
    ValidationError,
)
from app.utils.atomic import atomic_write_text, locked, read_json
from app.utils.redact import redact

logger = logging.getLogger(__name__)

TERMINAL_AUTH_CODES = frozenset({40140116, 40140119, 40140120, 40140137})
TRANSIENT_AUTH_CODES = frozenset({40110000, 40140121})
ACCESS_TOKEN_INVALID_CODES = frozenset({40140125, 40140126})

TOKEN_FORMAT_VERSION = 1


@dataclass(frozen=True, slots=True)
class TokenSet:
    access_token: str
    refresh_token: str
    expires_at: float
    obtained_at: float
    last_refresh_at: float
    auth_required: bool = False
    last_error: str = ""
    format_version: int = TOKEN_FORMAT_VERSION

    @property
    def expires_in(self) -> float:
        return max(0.0, self.expires_at - time.time())

    def is_expired(self, *, margin_seconds: float = 0.0, now: float | None = None) -> bool:
        now = time.time() if now is None else now
        return self.expires_at <= now + max(0.0, margin_seconds)

    def to_dict(self) -> dict[str, Any]:
        return {
            "format_version": self.format_version,
            "access_token": self.access_token,
            "refresh_token": self.refresh_token,
            "expires_at": self.expires_at,
            "obtained_at": self.obtained_at,
            "last_refresh_at": self.last_refresh_at,
            "auth_required": self.auth_required,
            "last_error": self.last_error,
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> TokenSet:
        return cls(
            access_token=str(payload.get("access_token", "")),
            refresh_token=str(payload.get("refresh_token", "")),
            expires_at=float(payload.get("expires_at", 0.0)),
            obtained_at=float(payload.get("obtained_at", 0.0)),
            last_refresh_at=float(payload.get("last_refresh_at", 0.0)),
            auth_required=bool(payload.get("auth_required", False)),
            last_error=str(payload.get("last_error", "")),
            format_version=int(payload.get("format_version", TOKEN_FORMAT_VERSION)),
        )

    def __repr__(self) -> str:  # never print secrets
        return (
            f"TokenSet(access_token='***', refresh_token='***', "
            f"expires_at={self.expires_at:.0f}, auth_required={self.auth_required})"
        )


class TokenStore:
    """Atomic JSON-backed credential store with a cross-process lock."""

    def __init__(self, path: str | Path, *, lock_timeout: float = 30.0) -> None:
        self.path = Path(path)
        self.lock_path = self.path.with_name(self.path.name + ".lock")
        self.lock_timeout = lock_timeout
        self._thread_lock = threading.RLock()

    def load(self) -> TokenSet | None:
        with self._thread_lock:
            payload = read_json(self.path, default=None)
            if not isinstance(payload, dict) or not payload.get("access_token"):
                return None
            try:
                return TokenSet.from_dict(payload)
            except (TypeError, ValueError):
                logger.warning("ignoring malformed token file %s", self.path)
                return None

    def save(self, tokens: TokenSet, *, lock: bool = True) -> None:
        """Persist both rotated tokens as one atomic unit.

        ``lock=False`` is used by :class:`TokenManager` when it already holds
        the cross-process lock (the lock is not re-entrant across file
        descriptors).
        """
        with self._thread_lock:
            if lock:
                guard = locked(self.lock_path, timeout=self.lock_timeout)
            else:
                guard = contextlib.nullcontext()
            with guard:
                atomic_write_text(
                    self.path,
                    json.dumps(tokens.to_dict(), indent=2, sort_keys=True) + "\n",
                    mode=0o600,
                )

    def clear(self) -> None:
        with self._thread_lock, contextlib.suppress(FileNotFoundError):
            self.path.unlink()

    @property
    def exists(self) -> bool:
        return self.path.exists()


class TokenManager:
    """Authorize and provide a valid access token.

    ``refresh()`` is serialized both in-process and across processes.  Every
    refresh is checked against the server's 60 second frequency limit.  A
    terminal refresh failure (40140116/19/20/37) sets ``auth_required`` and the
    caller must re-run the authorization flow; retrying is forbidden.
    """

    def __init__(
        self,
        settings: Cloud115Settings,
        *,
        store: TokenStore | None = None,
        http: httpx.Client | None = None,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
        refresh_margin_seconds: float = 300.0,
        min_refresh_interval_seconds: float = 60.0,
    ) -> None:
        self.settings = settings
        self.store = store or TokenStore(settings.token_file)
        self._owns_http = http is None
        self._http = http or httpx.Client(
            timeout=httpx.Timeout(
                settings.request_timeout_seconds,
                connect=settings.connect_timeout_seconds,
            ),
            follow_redirects=False,
            headers={"User-Agent": settings.user_agent},
        )
        self._clock = clock
        self._sleep = sleep
        self._rate_policy = RetryPolicy.for_cloud_settings(settings)
        self._passport_limit: tuple[float, RateLimitedError] | None = None
        self._refresh_margin = max(0.0, refresh_margin_seconds)
        self._min_refresh_interval = max(0.0, min_refresh_interval_seconds)
        self._lock = threading.RLock()

    # ------------------------------------------------------------------ setup
    def close(self) -> None:
        if self._owns_http:
            self._http.close()

    def __enter__(self) -> TokenManager:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _require_app(self) -> None:
        if not self.settings.app_id or not self.settings.app_secret:
            raise ConfigError(
                "115 app_id/app_secret are not configured; set them in config or "
                "environment variables NASB_115_APP_ID / NASB_115_APP_SECRET"
            )

    # ------------------------------------------------------------- authorize
    def authorization_url(self, *, state: str | None = None) -> tuple[str, str]:
        self._require_app()
        if not self.settings.redirect_uri:
            raise ConfigError("115 redirect_uri is not configured")
        state = state or secrets.token_urlsafe(24)
        query = urlencode(
            {
                "client_id": self.settings.app_id,
                "redirect_uri": self.settings.redirect_uri,
                "response_type": "code",
                "state": state,
            }
        )
        return f"{self.settings.passport_base}/open/authorize?{query}", state

    def exchange_code(
        self,
        code: str,
        *,
        redirect_uri: str | None = None,
        expected_state: str | None = None,
        state: str | None = None,
    ) -> TokenSet:
        self._require_app()
        if not code:
            raise ValidationError("authorization code is required")
        if expected_state is not None and state != expected_state:
            raise ValidationError("OAuth state mismatch; refusing to exchange the code")
        uri = redirect_uri or self.settings.redirect_uri
        if not uri:
            raise ConfigError("115 redirect_uri is not configured")
        response = self._post_urlencoded(
            "/open/authCodeToToken",
            {
                "client_id": self.settings.app_id,
                "client_secret": self.settings.app_secret,
                "code": code,
                "redirect_uri": uri,
                "grant_type": "authorization_code",
            },
        )
        data = self._extract_token_payload(response)
        tokens = self._tokens_from_payload(data, previous=None)
        with self._lock, locked(self.store.lock_path, timeout=self.store.lock_timeout):
            self.store.save(tokens, lock=False)
        logger.info("115 authorization completed")
        return tokens

    # ---------------------------------------------------------------- refresh
    def get_access_token(self, *, force_refresh: bool = False, fresh_only: bool = False) -> str:
        if fresh_only:
            # Low-priority reads must not wait for a concurrent refresh or
            # acquire the inter-process refresh lock themselves.
            if not self._lock.acquire(blocking=False):
                raise TransientUpstreamError("115 authorization is busy")
            try:
                return self._get_access_token(force_refresh=False, fresh_only=True)
            finally:
                self._lock.release()
        with self._lock:
            return self._get_access_token(force_refresh=force_refresh, fresh_only=False)

    def _get_access_token(self, *, force_refresh: bool, fresh_only: bool) -> str:
        tokens = self.store.load()
        if tokens is None or not tokens.access_token:
            raise AuthRequiredError("115 is not authorized; run the OAuth flow")
        if tokens.auth_required:
            raise AuthRequiredError(tokens.last_error or "115 authorization must be renewed")
        if force_refresh or tokens.is_expired(
            margin_seconds=self._refresh_margin, now=self._clock()
        ):
            if fresh_only:
                raise TransientUpstreamError("115 access token needs refresh")
            tokens = self.refresh()
        return tokens.access_token

    def refresh(self, *, force: bool = False) -> TokenSet:
        # The documented /open/refreshToken endpoint only needs the refresh
        # token; AppID/AppSecret are required for the initial code exchange.
        with self._lock, locked(self.store.lock_path, timeout=self.store.lock_timeout):
            current = self.store.load()
            if current is None or not current.refresh_token:
                raise AuthRequiredError("no refresh token is stored")
            if current.auth_required:
                raise AuthRequiredError(
                    current.last_error or "115 authorization must be renewed"
                )
            now = self._clock()
            since_last = now - current.last_refresh_at
            if (
                not force
                and current.last_refresh_at > 0
                and since_last < self._min_refresh_interval
            ):
                if not current.is_expired(now=now):
                    return current
                raise RateLimitedError(
                    "115 refresh rate limit (60s) is still active",
                    retry_after=max(1.0, self._min_refresh_interval - since_last),
                    details={"endpoint": "/open/refreshToken"},
                )
            response = self._post_urlencoded(
                "/open/refreshToken", {"refresh_token": current.refresh_token}
            )
            try:
                data = self._extract_token_payload(response)
            except AuthRequiredError as exc:
                failed = replace(
                    current,
                    auth_required=True,
                    last_error=f"refresh token rejected ({exc.upstream_code})",
                )
                self.store.save(failed, lock=False)
                raise
            except TransientUpstreamError:
                raise
            tokens = self._tokens_from_payload(data, previous=current)
            # Both tokens are rotated and must be persisted as one unit.
            self.store.save(tokens, lock=False)
            logger.info("115 access token refreshed")
            return tokens

    def reload_or_refresh(self, stale_access_token: str | None = None) -> TokenSet:
        """Handle 40140125/40140126 without blindly reusing the old token."""
        with self._lock:
            current = self.store.load()
            if (
                current is not None
                and current.access_token
                and current.access_token != stale_access_token
                and not current.is_expired(now=self._clock())
            ):
                return current
            if current is None:
                raise AuthRequiredError("115 is not authorized")
            if current.is_expired(now=self._clock()):
                return self.refresh()
            # Token is still valid by clock but the server rejected it; ask for
            # a fresh one once.  Respect the 60s frequency limit.
            return self.refresh()

    def mark_auth_required(self, message: str) -> None:
        with self._lock:
            current = self.store.load()
            if current is None:
                return
            self.store.save(
                replace(current, auth_required=True, last_error=message[:500])
            )

    def status(self) -> dict[str, Any]:
        tokens = self.store.load()
        if tokens is None:
            return {
                "configured": bool(self.settings.app_id and self.settings.app_secret),
                "authorized": False,
                "auth_required": False,
                "expires_at": None,
                "expires_in": None,
                "last_error": "",
            }
        return {
            "configured": bool(self.settings.app_id and self.settings.app_secret),
            "authorized": bool(tokens.access_token) and not tokens.auth_required,
            "auth_required": tokens.auth_required,
            "expires_at": tokens.expires_at,
            "expires_in": max(0.0, tokens.expires_at - self._clock()),
            "last_error": tokens.last_error,
        }

    # ------------------------------------------------------------- internals
    def _tokens_from_payload(
        self, data: dict[str, Any], *, previous: TokenSet | None
    ) -> TokenSet:
        access = str(data.get("access_token", "")).strip()
        refresh = str(data.get("refresh_token", "")).strip()
        if not access or not refresh:
            raise UpstreamError("115 token response is missing token fields")
        try:
            expires_in = float(data.get("expires_in") or 7200)
        except (TypeError, ValueError):
            expires_in = 7200.0
        now = self._clock()
        return TokenSet(
            access_token=access,
            refresh_token=refresh,
            expires_at=now + max(1.0, expires_in),
            obtained_at=now,
            last_refresh_at=now,
        )

    def _extract_token_payload(self, response: httpx.Response) -> dict[str, Any]:
        try:
            payload = response.json()
        except ValueError as exc:
            raise TransientUpstreamError(
                "115 passport returned a non-JSON response",
                http_status=response.status_code,
            ) from exc
        state = payload.get("state")
        ok = state in (1, True, "1")
        if not ok:
            code = _int_code(payload.get("code"))
            message = str(payload.get("message") or "115 passport request failed")
            if code in TERMINAL_AUTH_CODES:
                raise AuthRequiredError(
                    f"115 refresh token is no longer valid ({code}); re-authorize",
                    upstream_code=code,
                )
            if code in TRANSIENT_AUTH_CODES or response.status_code >= 500:
                raise TransientUpstreamError(
                    message, upstream_code=code, retryable=True
                )
            raise UpstreamError(
                f"{message} ({code})",
                upstream_code=code,
                details={"stage": "passport"},
            )
        data = payload.get("data")
        if not isinstance(data, dict):
            raise UpstreamError("115 token response has no data object")
        return data

    def _post_urlencoded(
        self, path: str, data: dict[str, Any]
    ) -> httpx.Response:
        with self._lock:
            if self._passport_limit is not None:
                until, limit = self._passport_limit
                remaining = until - time.monotonic()
                if remaining > 0:
                    raise RateLimitedError(
                        "115 passport cooldown is active", retry_after=remaining,
                        upstream_code=limit.upstream_code, details=dict(limit.details),
                    )
            return self._send_urlencoded(path, data)

    def _send_urlencoded(
        self, path: str, data: dict[str, Any]
    ) -> httpx.Response:
        url = f"{self.settings.passport_base}{path}"
        last_error: Exception | None = None
        for attempt in range(self.settings.max_retries + 1):
            try:
                response = self._http.post(
                    url,
                    data={k: str(v) for k, v in data.items()},
                    headers={"Content-Type": "application/x-www-form-urlencoded"},
                )
            except httpx.HTTPError as exc:
                last_error = exc
                if attempt >= self.settings.max_retries:
                    break
                self._sleep(
                    min(
                        self.settings.backoff_max_seconds,
                        self.settings.backoff_base_seconds * (2**attempt),
                    )
                )
                continue
            try:
                payload = response.json()
            except ValueError:
                payload = None
            code = _int_code(payload.get("code")) if isinstance(payload, dict) else None
            retry_after = parse_retry_after(response.headers.get("Retry-After"))
            if (
                response.status_code == 429 or code == 40140117
                or response.status_code == 503 and retry_after is not None
            ):
                if code == 40140117:
                    retry_after = max(60.0, retry_after or 0.0)
                delay = self._rate_policy.delay(0, retry_after=retry_after)
                limit = RateLimitedError(
                    "115 passport rate limited", retry_after=delay,
                    upstream_code=code if code == 40140117 else response.status_code,
                    details={"endpoint": path, "upstream_status": response.status_code},
                )
                self._passport_limit = (time.monotonic() + delay, limit)
                # The Open API caller may hold the shared FIFO slot. Return the
                # cooldown instead of sleeping/retrying while keeping that slot.
                raise limit
            if response.status_code >= 500:
                last_error = UpstreamError(
                    f"115 passport HTTP {response.status_code}",
                    http_status=response.status_code,
                    retryable=True,
                )
                if attempt >= self.settings.max_retries:
                    break
                self._sleep(
                    min(
                        self.settings.backoff_max_seconds,
                        self.settings.backoff_base_seconds * (2**attempt),
                    )
                )
                continue
            return response
        raise TransientUpstreamError(
            f"115 passport request failed: {type(last_error).__name__}"
        )


def _int_code(value: Any) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def redact_tokens(payload: Any) -> Any:
    """Convenience for callers that log token-adjacent structures."""
    return redact(payload)

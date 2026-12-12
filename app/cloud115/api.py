"""Typed client for the 115 Open API.

Only endpoints documented in ``docs/reference/115/*.txt`` are used.  The client:

* keeps 115 IDs as strings;
* refreshes OAuth credentials through :class:`TokenManager`;
* retries only requests that are safe to repeat (GET/read requests and HTTP
  429/5xx responses that were definitely rejected before execution);
* surfaces unknown write outcomes as ``RemoteWriteUncertainError`` so callers
  reconcile instead of blindly retrying;
* never logs credentials, pick codes or callback secrets.
"""

from __future__ import annotations

import datetime as dt
import logging
import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import httpx

from app.cloud115.errors import (
    RemoteNotFoundError,
    RemotePermissionError,
    RemoteSpaceError,
)
from app.cloud115.models import (
    CallbackData,
    as_bool,
    as_int,
    as_text,
    require_id,
    upload_target,
)
from app.cloud115.scheduler import FifoRequestScheduler, RetryPolicy, parse_retry_after
from app.cloud115.token import (
    ACCESS_TOKEN_INVALID_CODES,
    TERMINAL_AUTH_CODES,
    TokenManager,
)
from app.config import Cloud115Settings
from app.core.contracts import RemoteFileInfo
from app.errors import (
    AuthRequiredError,
    ConflictError,
    RateLimitedError,
    RemoteWriteUncertainError,
    TransientUpstreamError,
    UpstreamError,
    ValidationError,
)

logger = logging.getLogger(__name__)

NOT_FOUND_CODES = frozenset({20004})
TERMINAL_BUSINESS_AUTH_CODES = TERMINAL_AUTH_CODES
RATE_LIMIT_CODES = frozenset({40140117})
RATE_LIMIT_MARKERS = (
    "访问上限", "请求上限", "限流", "请求过于频繁", "请求太频繁",
    "访问过于频繁", "访问太频繁", "操作过于频繁", "操作太频繁",
    "too many requests", "rate limit",
)


@dataclass(frozen=True, slots=True)
class DriveEntry:
    file_id: str
    parent_id: str
    name: str
    is_folder: bool
    size: int = 0
    sha1: str = ""
    pick_code: str = ""
    uploaded_at: int | None = None
    updated_at: int | None = None
    raw: Mapping[str, Any] = field(default_factory=dict, repr=False)

    def to_remote_file(self) -> RemoteFileInfo:
        return RemoteFileInfo(
            file_id=self.file_id,
            parent_id=self.parent_id,
            name=self.name,
            is_folder=self.is_folder,
            size=self.size,
            sha1=self.sha1,
            pick_code=self.pick_code,
            updated_at=self.updated_at,
        )


@dataclass(frozen=True, slots=True)
class FilePage:
    entries: tuple[DriveEntry, ...]
    total: int | None
    offset: int
    limit: int

    @property
    def has_more(self) -> bool:
        if not self.entries:
            return False
        if self.total is not None:
            return self.offset + len(self.entries) < self.total
        return len(self.entries) >= self.limit


@dataclass(frozen=True, slots=True)
class UserInfo:
    user_id: str
    user_name: str
    total_bytes: int
    remain_bytes: int
    used_bytes: int
    vip_level: str
    vip_expire: int
    has_tp_rights: bool
    raw: Mapping[str, Any] = field(default_factory=dict, repr=False)


@dataclass(frozen=True, slots=True)
class UploadToken:
    access_key_id: str
    access_key_secret: str
    security_token: str
    expiration: float
    endpoint: str
    rate_bytes_per_second: int = 0
    raw: Mapping[str, Any] = field(default_factory=dict, repr=False)

    @property
    def expired(self) -> bool:
        return self.expiration <= time.time()


@dataclass(frozen=True, slots=True)
class UploadInit:
    status: int
    code: int
    pick_code: str
    target: str
    bucket: str
    object_key: str
    endpoint: str
    callback: CallbackData
    sign_key: str
    sign_check: str
    file_id: str
    raw: Mapping[str, Any] = field(default_factory=dict, repr=False)


@dataclass(frozen=True, slots=True)
class UploadResume:
    target: str
    pick_code: str
    bucket: str
    object_key: str
    endpoint: str
    callback: CallbackData
    version: str = ""
    raw: Mapping[str, Any] = field(default_factory=dict, repr=False)


@dataclass(frozen=True, slots=True)
class DownloadInfo:
    file_id: str
    file_name: str
    file_size: int
    sha1: str
    pick_code: str
    url: str


class Open115Client:
    """HTTP client for the documented 115 Open API."""

    def __init__(
        self,
        settings: Cloud115Settings,
        *,
        tokens: TokenManager | None = None,
        http: httpx.Client | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.settings = settings
        self._owns_tokens = tokens is None
        self.tokens = tokens or TokenManager(settings)
        self._owns_http = http is None
        self._http = http or httpx.Client(
            timeout=httpx.Timeout(
                settings.request_timeout_seconds,
                connect=settings.connect_timeout_seconds,
            ),
            follow_redirects=False,
            headers={"User-Agent": settings.user_agent},
        )
        self._sleep = sleep
        self._token_lock = threading.Lock()
        self.scheduler = FifoRequestScheduler(
            RetryPolicy.for_cloud_settings(settings),
        )
        self._upload_token: UploadToken | None = None

    # -------------------------------------------------------------- lifecycle
    def close(self) -> None:
        if self._owns_http:
            self._http.close()
        if self._owns_tokens:
            self.tokens.close()

    def __enter__(self) -> Open115Client:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # ---------------------------------------------------------------- helpers
    def _url(self, path: str) -> str:
        if not path.startswith("/"):
            path = "/" + path
        return f"{self.settings.api_base}{path}"

    def _headers(self) -> dict[str, str]:
        token = (
            self.tokens.get_access_token(fresh_only=True)
            if self.scheduler.is_fail_fast else self.tokens.get_access_token()
        )
        return {"Authorization": f"Bearer {token}"}

    @staticmethod
    def _form_value(value: Any) -> str:
        if isinstance(value, bool):
            return "1" if value else "0"
        return str(value)

    def _multipart(self, form: Mapping[str, Any]) -> dict[str, tuple[None, str]]:
        return {
            str(key): (None, self._form_value(value))
            for key, value in form.items()
            if value is not None
        }

    def _call(
        self,
        method: str,
        path: str,
        *,
        form: Mapping[str, Any] | None = None,
        params: Mapping[str, Any] | None = None,
        idempotent: bool = False,
        allow_codes: frozenset[int] = frozenset(),
    ) -> dict[str, Any]:
        url = self._url(path)
        query = (
            {str(k): self._form_value(v) for k, v in params.items() if v is not None}
            if params
            else None
        )
        body = self._multipart(form) if form is not None else None
        token_retried = False
        attempt = 0
        rate_attempt = 0
        fail_fast = self.scheduler.is_fail_fast
        request_options = {}
        if fail_fast:
            request_options["timeout"] = httpx.Timeout(**{
                phase: min(value, 5.0) if value is not None else 5.0
                for phase, value in self._http.timeout.as_dict().items()
            })
        while True:
            payload: Any = None
            json_error: ValueError | None = None
            try:
                with self.scheduler.slot():
                    try:
                        headers = self._headers()
                    except RateLimitedError as exc:
                        self._record_passport_limit(exc)
                        raise
                    response = self._http.request(
                        method,
                        url,
                        params=query,
                        files=body,
                        headers=headers,
                        **request_options,
                    )
                    if response.status_code == 429:
                        self.scheduler.on_rate_limit(
                            rate_attempt, endpoint=path, upstream_code=429,
                            upstream_status=429,
                            retry_after=parse_retry_after(response.headers.get("Retry-After")),
                        )
                        rate_attempt += 1
                        continue
                    if response.status_code == 503:
                        retry_after = parse_retry_after(response.headers.get("Retry-After"))
                        if retry_after is not None:
                            self.scheduler.penalize(
                                attempt, retry_after=retry_after, endpoint=path,
                                upstream_code=503, upstream_status=503,
                            )
                    if response.status_code < 500:
                        try:
                            payload = response.json()
                        except ValueError as exc:
                            json_error = exc
                        if isinstance(payload, dict) and _is_rate_limited(payload):
                            code = _code(payload)
                            retry_after = parse_retry_after(response.headers.get("Retry-After"))
                            # 40140117 is the documented refresh frequency limit.
                            if code in RATE_LIMIT_CODES:
                                retry_after = max(60.0, retry_after or 0.0)
                            self.scheduler.on_rate_limit(
                                rate_attempt, endpoint=path, upstream_code=code,
                                upstream_status=response.status_code, retry_after=retry_after,
                            )
                            rate_attempt += 1
                            continue
                        if (
                            isinstance(payload, dict)
                            and _code(payload) in ACCESS_TOKEN_INVALID_CODES
                            and not token_retried
                        ):
                            if fail_fast:
                                raise TransientUpstreamError("115 access token needs refresh")
                            token_retried = True
                            try:
                                self.tokens.reload_or_refresh(stale_access_token=headers["Authorization"][7:])
                            except RateLimitedError as exc:
                                self._record_passport_limit(exc)
                                raise
                            continue
            except (httpx.ConnectError, httpx.ConnectTimeout) as exc:
                # The request never reached the server; safe to retry even for
                # non-idempotent calls.
                if not fail_fast and attempt < self.settings.max_retries:
                    self._sleep(self._backoff(attempt))
                    attempt += 1
                    continue
                raise TransientUpstreamError(
                    f"cannot connect to 115: {type(exc).__name__}"
                ) from exc
            except httpx.HTTPError as exc:
                if not fail_fast and idempotent and attempt < self.settings.max_retries:
                    self._sleep(self._backoff(attempt))
                    attempt += 1
                    continue
                if idempotent:
                    raise TransientUpstreamError(
                        f"115 request failed ({type(exc).__name__})", details={"path": path}
                    ) from exc
                raise RemoteWriteUncertainError(
                    f"115 request outcome unknown ({type(exc).__name__})",
                    details={"path": path, "method": method},
                ) from exc

            if response.status_code >= 500:
                if not fail_fast and idempotent and attempt < self.settings.max_retries:
                    self._sleep(self._backoff(attempt))
                    attempt += 1
                    continue
                raise UpstreamError(
                    f"115 API HTTP {response.status_code}",
                    http_status=response.status_code,
                    retryable=True,
                    details={"path": path, "uncertain": not idempotent},
                )

            if json_error is not None:
                if not fail_fast and idempotent and attempt < self.settings.max_retries:
                    self._sleep(self._backoff(attempt))
                    attempt += 1
                    continue
                raise UpstreamError(
                    "115 API returned non-JSON data",
                    http_status=response.status_code,
                    details={"path": path},
                ) from json_error
            if not isinstance(payload, dict):
                raise UpstreamError(
                    "115 API returned an unexpected payload: "
                    f"path={path!r}, method={method}, "
                    f"payload_type={type(payload).__name__}"
                )

            code = _code(payload)
            state_ok = _state_ok(payload)
            if code in TERMINAL_BUSINESS_AUTH_CODES:
                self.tokens.mark_auth_required(
                    f"115 API returned terminal code {code}"
                )
                raise AuthRequiredError(
                    f"115 authorization must be renewed ({code})",
                    upstream_code=code,
                )
            if code in allow_codes:
                return payload
            if not state_ok:
                self._raise_business_error(payload, path=path)
            return payload

    def _record_passport_limit(self, error: RateLimitedError) -> None:
        error.retry_after = self.scheduler.penalize(
            0, retry_after=error.retry_after, endpoint=error.details.get("endpoint"),
            upstream_code=error.upstream_code,
            upstream_status=error.details.get("upstream_status"),
        )

    def _backoff(self, attempt: int) -> float:
        return min(
            self.settings.backoff_max_seconds,
            self.settings.backoff_base_seconds * (2**attempt),
        )

    def _raise_business_error(self, payload: Mapping[str, Any], *, path: str) -> None:
        code = _code(payload)
        message = as_text(payload.get("message")) or f"115 API error ({code})"
        details = {"path": path, "upstream_code": code}
        if code in NOT_FOUND_CODES or "文件不存在" in message or "不存在" in message:
            raise RemoteNotFoundError(message, upstream_code=code, details=details)
        if "空间不足" in message or "quota" in message.lower():
            raise RemoteSpaceError(message, upstream_code=code, details=details)
        if "权限" in message or "无权" in message:
            raise RemotePermissionError(message, upstream_code=code, details=details)
        if code in TERMINAL_AUTH_CODES:
            raise AuthRequiredError(message, upstream_code=code)
        raise UpstreamError(message, upstream_code=code, details=details)

    # ------------------------------------------------------------------ user
    def user_info(self) -> UserInfo:
        payload = self._call("GET", "/open/user/info", idempotent=True)
        data = _data(payload)
        space = data.get("rt_space_info") if isinstance(data, dict) else {}
        if not isinstance(space, dict):
            space = {}
        total = as_int(_nested(space, "all_total", "size"))
        remain = as_int(_nested(space, "all_remain", "size"))
        used = as_int(_nested(space, "all_use", "size")) or max(0, total - remain)
        vip = data.get("vip_info") if isinstance(data, dict) else {}
        if not isinstance(vip, dict):
            vip = {}
        tp = vip.get("tp_rights") if isinstance(vip.get("tp_rights"), dict) else {}
        return UserInfo(
            user_id=as_text(data.get("user_id")),
            user_name=as_text(data.get("user_name")),
            total_bytes=total,
            remain_bytes=remain,
            used_bytes=used,
            vip_level=as_text(vip.get("level_name")),
            vip_expire=as_int(vip.get("expire")),
            has_tp_rights=bool(as_int(tp.get("is_tp_rights"))),
            raw=data if isinstance(data, dict) else {},
        )

    # --------------------------------------------------------------- folders
    @staticmethod
    def _entry_from_list_item(item: Mapping[str, Any]) -> DriveEntry:
        file_id = as_text(item.get("fid") or item.get("file_id"))
        if not file_id:
            raise UpstreamError(
                "115 file list item has no file id: "
                f"name={as_text(item.get('fn') or item.get('file_name'))!r}, "
                f"parent_id={as_text(item.get('pid') or item.get('parent_id'))!r}"
            )
        fc = item.get("fc")
        if fc is not None:
            is_folder = as_text(fc) == "0"
        else:
            is_folder = as_text(item.get("file_category", "1")) == "0"
        return DriveEntry(
            file_id=file_id,
            parent_id=as_text(item.get("pid") or item.get("parent_id")),
            name=as_text(item.get("fn") or item.get("file_name")),
            is_folder=is_folder,
            size=as_int(item.get("fs") if "fs" in item else item.get("file_size")),
            sha1=as_text(item.get("sha1")),
            pick_code=as_text(item.get("pc") or item.get("pick_code")),
            uploaded_at=_opt_int(item.get("uppt") or item.get("ptime")),
            updated_at=_opt_int(item.get("uet") or item.get("utime")),
            raw=item,
        )

    @staticmethod
    def _entry_from_info(data: Mapping[str, Any], *, fallback_parent: str = "") -> DriveEntry:
        file_id = as_text(data.get("file_id") or data.get("fid"))
        if not file_id:
            raise UpstreamError(
                "115 file info has no file id: "
                f"name={as_text(data.get('file_name'))!r}, "
                f"parent_id={fallback_parent!r}"
            )
        category = as_text(data.get("file_category"))
        is_folder = category == "0"
        parent = fallback_parent
        paths = data.get("paths")
        if isinstance(paths, list) and paths:
            last = paths[-1]
            if isinstance(last, dict):
                parent = as_text(last.get("file_id")) or parent
        return DriveEntry(
            file_id=file_id,
            parent_id=parent,
            name=as_text(data.get("file_name")),
            is_folder=is_folder,
            size=as_int(data.get("size_byte") if "size_byte" in data else data.get("file_size")),
            sha1=as_text(data.get("sha1")),
            pick_code=as_text(data.get("pick_code")),
            uploaded_at=_opt_int(data.get("ptime")),
            updated_at=_opt_int(data.get("utime")),
            raw=data,
        )

    def list_files(
        self,
        parent_id: str = "0",
        *,
        limit: int = 1150,
        offset: int = 0,
        order: str = "user_ptime",
        ascending: bool = False,
    ) -> FilePage:
        limit = max(1, min(int(limit), 1150))
        params = {
            "cid": require_id(parent_id or "0", "parent_id"),
            "limit": limit,
            "offset": max(0, int(offset)),
            "o": order,
            "asc": 1 if ascending else 0,
            # 115 defaults show_dir=0 and then omits child folders entirely.
            # Without this, ensure_folder can never discover an existing shard
            # folder and every later backup fails with "directory already exists".
            "show_dir": 1,
        }
        payload = self._call("GET", "/open/ufile/files", params=params, idempotent=True)
        items = payload.get("data")
        if not isinstance(items, list) or any(not isinstance(item, dict) for item in items):
            raise UpstreamError(
                "115 folder listing is malformed: "
                f"parent_id={parent_id!r}, offset={offset}, limit={limit}, "
                f"data_type={type(items).__name__}"
            )
        entries = tuple(
            self._entry_from_list_item(item) for item in items
        )
        total_value = payload.get("count")
        if total_value is not None and (
            not str(total_value).isascii() or not str(total_value).isdigit()
        ):
            raise UpstreamError(
                "115 folder listing count is malformed: "
                f"parent_id={parent_id!r}, offset={offset}, count={total_value!r}"
            )
        total = int(total_value) if total_value is not None else None
        return FilePage(entries=entries, total=total, offset=max(0, int(offset)), limit=limit)

    def iter_folder(
        self, parent_id: str, *, page_size: int = 1150, order: str = "user_ptime"
    ) -> Iterator[DriveEntry]:
        offset = 0
        seen: set[str] = set()
        expected_total: int | None = None
        while True:
            page = self.list_files(parent_id, limit=page_size, offset=offset, order=order)
            end = offset + len(page.entries)
            if page.total is not None:
                if (
                    (expected_total is not None and page.total != expected_total)
                    or end > page.total
                    or (not page.entries and end < page.total)
                ):
                    raise UpstreamError(
                        "115 folder listing changed or is incomplete: "
                        f"parent_id={parent_id!r}, offset={offset}, "
                        f"page_total={page.total}, expected_total={expected_total}, "
                        f"page_end={end}"
                    )
                expected_total = page.total
            elif expected_total is not None:
                raise UpstreamError(
                    "115 folder listing omitted its count during pagination: "
                    f"parent_id={parent_id!r}, offset={offset}, "
                    f"expected_total={expected_total}"
                )
            for entry in page.entries:
                if entry.file_id in seen:
                    raise UpstreamError(
                        "115 folder listing returned duplicate file ids; "
                        "treating the listing as incomplete"
                    )
                seen.add(entry.file_id)
                yield entry
            if not page.has_more:
                return
            offset = end

    def list_all(self, parent_id: str, *, page_size: int = 1150) -> list[DriveEntry]:
        return list(self.iter_folder(parent_id, page_size=page_size))

    def folder_info(self, file_id: str) -> DriveEntry:
        payload = self._call(
            "GET",
            "/open/folder/get_info",
            params={"file_id": require_id(file_id, "file_id")},
            idempotent=True,
        )
        return self._entry_from_info(_data(payload))

    def folder_info_by_path(self, path: str) -> DriveEntry:
        if not path:
            raise ValidationError("path is required")
        payload = self._call(
            "POST",
            "/open/folder/get_info",
            form={"path": path},
            idempotent=True,
        )
        return self._entry_from_info(_data(payload))

    def folder_add(self, parent_id: str, name: str) -> DriveEntry:
        if not name:
            raise ValidationError("folder name is required")
        parent = require_id(parent_id or "0", "parent_id")
        payload = self._call(
            "POST",
            "/open/folder/add",
            form={"pid": parent, "file_name": name},
        )
        data = _data(payload)
        file_id = as_text(data.get("file_id"))
        if not file_id:
            raise UpstreamError(
                "115 folder/add returned no folder id: "
                f"parent_id={parent_id!r}, name={name!r}"
            )
        return DriveEntry(
            file_id=file_id,
            parent_id=parent,
            name=as_text(data.get("file_name")) or name,
            is_folder=True,
            raw=data,
        )

    def ensure_folder(self, parent_id: str, name: str) -> DriveEntry:
        """Find an exact child folder or create it, reconciling unknown writes."""
        parent = require_id(parent_id or "0", "parent_id")
        for entry in self.iter_folder(parent):
            if entry.name == name:
                if not entry.is_folder:
                    raise ConflictError(
                        f"a file named {name!r} already exists in folder {parent}"
                    )
                return entry
        try:
            created = self.folder_add(parent, name)
        except RateLimitedError:
            raise
        except (RemoteWriteUncertainError, TransientUpstreamError) as exc:
            created = self._reconcile_folder_create(parent, name, exc)
        except UpstreamError as exc:
            # A concurrent or previously interrupted create can make folder/add
            # report an already-existing name even when the child listing was
            # stale. Reconcile against the authoritative child list instead of
            # failing the whole backup.
            if not _is_already_exists_error(exc):
                raise
            created = self._reconcile_folder_create(parent, name, exc)
        # Verify the created folder is a child of the requested parent.
        try:
            info = self.folder_info(created.file_id)
        except RemoteNotFoundError:
            info = created
        if not info.is_folder or info.name != name:
            raise UpstreamError(
                "created 115 folder identity does not match the request: "
                f"expected parent={parent_id!r}, name={name!r}; "
                f"got parent={info.parent_id!r}, name={info.name!r}"
            )
        return info

    def _reconcile_folder_create(
        self, parent: str, name: str, original: Exception
    ) -> DriveEntry:
        for attempt in range(self.settings.upload_visibility_attempts):
            try:
                matches = [
                    entry
                    for entry in self.iter_folder(parent)
                    if entry.name == name and entry.is_folder
                ]
            except RateLimitedError:
                raise
            except UpstreamError:
                matches = []
            if len(matches) == 1:
                return matches[0]
            if len(matches) > 1:
                raise RemoteWriteUncertainError(
                    f"multiple folders named {name!r} appeared in folder {parent}"
                ) from original
            self._sleep(
                max(0.0, self.settings.upload_visibility_delay_seconds)
                * (attempt + 1)
            )
        raise RemoteWriteUncertainError(
            f"folder creation outcome is unknown for {name!r} in {parent}"
        ) from original

    def resolve_path(self, path: str, *, create: bool = False) -> DriveEntry:
        if not path.startswith("/"):
            raise ValidationError("115 path must start with '/'")
        segments = [segment for segment in path.split("/") if segment]
        parent = "0"
        current: DriveEntry | None = None
        for index, segment in enumerate(segments):
            if segment in {".", ".."}:
                raise ValidationError("path must not contain '.' or '..'")
            matches = [
                entry
                for entry in self.iter_folder(parent)
                if entry.name == segment
            ]
            if len(matches) > 1:
                raise ConflictError(f"ambiguous 115 path segment {segment!r}")
            if not matches:
                if not create:
                    raise RemoteNotFoundError(f"115 path not found: {path}")
                current = self.ensure_folder(parent, segment)
            else:
                current = matches[0]
            is_last = index == len(segments) - 1
            if not current.is_folder and not is_last:
                raise ConflictError(f"115 path component is a file: {segment!r}")
            parent = current.file_id
        if current is None:
            raise ValidationError("path resolves to the drive root; use folder '0'")
        return current

    # ------------------------------------------------------------- file ops
    def delete_files(self, parent_id: str, file_ids: Sequence[str]) -> list[str]:
        ids = [require_id(file_id, "file_id") for file_id in file_ids]
        if not ids:
            return []
        self._call(
            "POST",
            "/open/ufile/delete",
            form={
                "file_ids": ",".join(ids),
                "parent_id": require_id(parent_id or "0", "parent_id"),
            },
        )
        # A successful response only means "accepted"; the caller must confirm
        # each ID afterwards (requirement 6.1 / 12.3).
        return ids

    def update_file(
        self, file_id: str, *, name: str | None = None, star: bool | None = None
    ) -> dict[str, Any]:
        if name is None and star is None:
            raise ValidationError("provide name and/or star")
        form: dict[str, Any] = {"file_id": require_id(file_id, "file_id")}
        if name is not None:
            form["file_name"] = name
        if star is not None:
            form["star"] = 1 if star else 0
        return _data(self._call("POST", "/open/ufile/update", form=form))

    def move_files(self, file_ids: Sequence[str], target_folder_id: str) -> None:
        ids = [require_id(fid, "file_id") for fid in file_ids]
        if not ids:
            return
        self._call(
            "POST",
            "/open/ufile/move",
            form={
                "file_ids": ",".join(ids),
                "to_cid": require_id(target_folder_id or "0", "to_cid"),
            },
        )

    def copy_files(self, file_ids: Sequence[str], target_folder_id: str) -> None:
        ids = [require_id(fid, "file_id") for fid in file_ids]
        if not ids:
            return
        self._call(
            "POST",
            "/open/ufile/copy",
            form={
                "pid": require_id(target_folder_id or "0", "pid"),
                "file_id": ",".join(ids),
            },
        )

    def search(
        self, keyword: str, *, limit: int = 100, offset: int = 0
    ) -> FilePage:
        if not keyword:
            raise ValidationError("search keyword is required")
        payload = self._call(
            "GET",
            "/open/ufile/search",
            params={
                "search_value": keyword[:40],
                "limit": max(1, min(limit, 1150)),
                "offset": max(0, offset),
            },
            idempotent=True,
        )
        items = payload.get("data") or []
        entries = tuple(
            self._entry_from_list_item(item) for item in items if isinstance(item, dict)
        )
        return FilePage(entries=entries, total=as_int(payload.get("count")), offset=offset, limit=limit)

    # ------------------------------------------------------------- downloads
    def download_url(self, pick_code: str) -> DownloadInfo:
        if not pick_code:
            raise ValidationError("pick_code is required")
        payload = self._call(
            "POST",
            "/open/ufile/downurl",
            form={"pick_code": pick_code},
            idempotent=True,
        )
        data = _data(payload)
        if not isinstance(data, dict) or not data:
            raise RemoteNotFoundError("115 downurl returned no file entry")
        for file_id, item in data.items():
            if not isinstance(item, dict):
                continue
            entry_pick = as_text(item.get("pick_code"))
            if entry_pick and entry_pick != pick_code:
                continue
            url_value = item.get("url")
            if isinstance(url_value, dict):
                url_value = url_value.get("url")
            url = as_text(url_value)
            if not url:
                continue
            return DownloadInfo(
                file_id=as_text(file_id),
                file_name=as_text(item.get("file_name")),
                file_size=as_int(item.get("file_size")),
                sha1=as_text(item.get("sha1")),
                pick_code=entry_pick or pick_code,
                url=url,
            )
        raise RemoteNotFoundError("115 downurl returned no usable download URL")

    # --------------------------------------------------------------- uploads
    def upload_get_token(self, *, force: bool = False) -> UploadToken:
        with self._token_lock:
            cached = self._upload_token
            if (
                not force
                and cached is not None
                and cached.expiration - time.time() > 60
            ):
                return cached
            payload = self._call(
                "GET",
                "/open/upload/get_token",
                params={"upload_v2": 1},
                idempotent=True,
            )
            data = _data(payload)
            endpoint = as_text(data.get("endpoint")).rstrip("/")
            access_key = as_text(data.get("AccessKeyId"))
            secret = as_text(data.get("AccessKeySecret"))
            security = as_text(data.get("SecurityToken"))
            if not endpoint or not access_key or not secret or not security:
                missing = [
                    key
                    for key in (
                        "AccessKeyId",
                        "AccessKeySecret",
                        "SecurityToken",
                        "Expiration",
                        "Endpoint",
                    )
                    if not as_text(data.get(key))
                ]
                raise UpstreamError(
                    "115 upload token response is incomplete: "
                    f"missing={missing}, endpoint={endpoint!r}"
                )
            expiration = _parse_expiration(data.get("Expiration"))
            rate = 0
            transfer = data.get("transfer_config")
            if isinstance(transfer, dict):
                candidate = as_int(transfer.get("rate"))
                if 102400 <= candidate <= 104857600:
                    rate = candidate
            token = UploadToken(
                access_key_id=access_key,
                access_key_secret=secret,
                security_token=security,
                expiration=expiration,
                endpoint=endpoint,
                rate_bytes_per_second=rate,
                raw=data,
            )
            self._upload_token = token
            return token

    def invalidate_upload_token(self) -> None:
        with self._token_lock:
            self._upload_token = None

    def upload_init(
        self,
        *,
        file_name: str,
        file_size: int,
        target_folder_id: str,
        file_sha1: str,
        prefix_sha1: str = "",
        pick_code: str = "",
        topupload: int = 0,
        sign_key: str = "",
        sign_val: str = "",
        upload_path: str = "",
    ) -> UploadInit:
        if file_size < 0:
            raise ValidationError("file_size must be non-negative")
        if not file_sha1:
            raise ValidationError("file_sha1 is required")
        form: dict[str, Any] = {
            "file_name": file_name,
            "file_size": int(file_size),
            "target": upload_target(target_folder_id),
            "fileid": file_sha1.upper(),
            "topupload": int(topupload),
            "upload_v2": 1,
        }
        if prefix_sha1:
            form["preid"] = prefix_sha1.upper()
        if pick_code:
            form["pick_code"] = pick_code
        if sign_key and sign_val:
            form["sign_key"] = sign_key
            form["sign_val"] = sign_val.upper()
        if upload_path:
            form["path"] = upload_path
        payload = self._call(
            "POST",
            "/open/upload/init",
            form=form,
            allow_codes=frozenset({700, 701, 702}),
        )
        data = _data(payload)
        callback = CallbackData.from_payload(data.get("callback"))
        return UploadInit(
            status=as_int(data.get("status")),
            code=as_int(payload.get("code")),
            pick_code=as_text(data.get("pick_code")),
            target=as_text(data.get("target")) or upload_target(target_folder_id),
            bucket=as_text(data.get("bucket")),
            object_key=as_text(data.get("object")),
            endpoint=as_text(data.get("endpoint")).rstrip("/"),
            callback=callback,
            sign_key=as_text(data.get("sign_key")),
            sign_check=as_text(data.get("sign_check")),
            file_id=as_text(data.get("file_id")),
            raw=data,
        )

    def upload_resume(
        self,
        *,
        file_size: int,
        target_folder_id: str,
        file_sha1: str,
        pick_code: str,
    ) -> UploadResume:
        if not pick_code:
            raise ValidationError("pick_code is required for resume")
        payload = self._call(
            "POST",
            "/open/upload/resume",
            form={
                "file_size": int(file_size),
                "target": upload_target(target_folder_id),
                "fileid": file_sha1.upper(),
                "pick_code": pick_code,
                "upload_v2": 1,
            },
        )
        data = _data(payload)
        endpoint = as_text(data.get("endpoint")).rstrip("/")
        if not endpoint:
            raise UpstreamError(
                "115 upload/resume response has no endpoint: "
                f"pick_code={pick_code!r}, target={data.get('target')!r}, "
                f"bucket={data.get('bucket')!r}, object={data.get('object')!r}"
            )
        return UploadResume(
            target=as_text(data.get("target")) or upload_target(target_folder_id),
            pick_code=as_text(data.get("pick_code")) or pick_code,
            bucket=as_text(data.get("bucket")),
            object_key=as_text(data.get("object")),
            endpoint=endpoint,
            callback=CallbackData.from_payload(data.get("callback")),
            version=as_text(data.get("version")),
            raw=data,
        )


def _data(payload: Mapping[str, Any]) -> dict[str, Any]:
    data = payload.get("data")
    return data if isinstance(data, dict) else {}


def _code(payload: Mapping[str, Any]) -> int | None:
    try:
        return int(payload.get("code"))
    except (TypeError, ValueError):
        return None


def _state_ok(payload: Mapping[str, Any]) -> bool:
    if "state" in payload:
        return as_bool(payload.get("state"))
    return _code(payload) == 0


_ALREADY_EXISTS_MARKERS = (
    "已存在", "名称已存在", "already exists", "already exist",
)


def _is_already_exists_error(exc: Exception) -> bool:
    message = str(getattr(exc, "message", exc)).casefold()
    return any(marker.casefold() in message for marker in _ALREADY_EXISTS_MARKERS)


def _is_rate_limited(payload: Mapping[str, Any]) -> bool:
    code = _code(payload)
    if code in RATE_LIMIT_CODES:
        return True
    if code in NOT_FOUND_CODES or code in TERMINAL_AUTH_CODES or code in ACCESS_TOKEN_INVALID_CODES:
        return False
    message = as_text(payload.get("message")).casefold()
    return not _state_ok(payload) and any(marker in message for marker in RATE_LIMIT_MARKERS)


def _nested(mapping: Mapping[str, Any], *keys: str) -> Any:
    current: Any = mapping
    for key in keys:
        if not isinstance(current, dict):
            return None
        current = current.get(key)
    return current


def _opt_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _parse_expiration(value: Any) -> float:
    if value is None or value == "":
        return time.time() + 300
    if isinstance(value, (int, float)):
        number = float(value)
        # Heuristic: milliseconds timestamps are much larger than seconds.
        return number / 1000 if number > 10_000_000_000 else number
    text = str(value).strip()
    try:
        number = float(text)
        return number / 1000 if number > 10_000_000_000 else number
    except ValueError:
        pass
    try:
        parsed = dt.datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return time.time() + 300
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.UTC)
    return parsed.timestamp()

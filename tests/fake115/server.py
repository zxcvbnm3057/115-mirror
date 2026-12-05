"""A local, dependency-free fake of the 115 Open API + Aliyun OSS upload flow.

The fake is designed for integration tests: it speaks the documented 115 wire
protocol (JSON envelopes, error codes, OAuth token rotation, drive CRUD,
download URLs and upload scheduling) and hosts a path-style Aliyun OSS
SigV1 endpoint on the same HTTP server so the real client code can be pointed
at :meth:`Fake115Server.base_url`.

Example::

    server = Fake115Server()
    base = server.start()
    try:
        ...  # exercise app.cloud115 against base
    finally:
        server.stop()

Only the Python standard library is used.
"""

from __future__ import annotations

import contextlib
import hashlib
import hmac
import json
import re
import secrets
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, unquote, urlencode, urlsplit

from . import oss

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------


@dataclass
class Fake115Config:
    """Knobs for :class:`Fake115Server`.

    The first block mirrors the public contract used by app/cloud115 tests;
    the extra fields are convenience knobs for fault injection / OSS auth.
    """

    app_id: str = "test-app"
    app_secret: str = "test-secret"
    redirect_uri: str = "http://localhost/callback"
    user_id: int = 10001
    user_name: str = "tester"
    access_token: str = "access-token-1"
    refresh_token: str = "refresh-token-1"
    first_file_id: int = 1000
    first_folder_id: int = 500
    deletion_mode: str = "immediate"  # immediate | delayed | manual
    deletion_delay_seconds: float = 0.0
    enable_sign_challenge: bool = False
    default_instant_upload: bool = False
    page_limit_max: int = 1150
    # --- extra knobs (not required by the contract) -----------------------
    refresh_min_interval_seconds: float = 0.0
    skip_oss_signature_check: bool = False
    allow_duplicate_folder_names: bool = True
    storage_total_bytes: int = 1024**4  # 1 TiB
    upload_rate: int = 0  # bytes/second, 0 = unlimited
    download_url_ttl: int = 300
    oss_access_key_id: str = "fake115-access-key"
    oss_access_key_secret: str = "fake115-access-secret"
    oss_security_token: str = "fake115-security-token"
    max_body_bytes: int = 64 * 1024 * 1024


# ---------------------------------------------------------------------------
# Internal state objects
# ---------------------------------------------------------------------------


@dataclass
class _Node:
    file_id: str
    parent_id: str
    name: str
    is_file: bool
    size: int
    sha1: str
    pick_code: str
    seq: int
    created_at: int
    updated_at: int
    star: bool = False
    area: str = "1"
    deleted: bool = False
    pending_delete: str | None = None  # "delayed" | "manual"
    delete_at: float | None = None
    visible_at: float = 0.0


@dataclass
class _UploadSession:
    pick_code: str
    file_name: str
    file_size: int
    sha1: str
    target: str
    parent_id: str
    bucket: str
    object_key: str
    status: str = "initiated"
    upload_id: str | None = None
    content: bytes | None = None
    file_id: str | None = None
    upload_v2: bool = False


@dataclass
class _MultipartUpload:
    upload_id: str
    bucket: str
    key: str
    pick_code: str
    parts: dict[int, bytes] = field(default_factory=dict)
    completed: bool = False
    result_xml: str = ""


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


class _PayloadTooLarge(Exception):
    pass


class _LengthRequired(Exception):
    pass


class _BadRequest(Exception):
    pass


_TARGET_RE = re.compile(r"^U_1_(\d+)$")

_FILE_TYPE_SUFFIXES: dict[int, set[str]] = {
    1: {
        "pdf",
        "doc",
        "docx",
        "txt",
        "md",
        "xls",
        "xlsx",
        "ppt",
        "pptx",
        "csv",
        "rtf",
        "odt",
    },
    2: {"jpg", "jpeg", "png", "gif", "bmp", "webp", "svg", "tif", "tiff", "heic"},
    3: {"mp3", "wav", "flac", "aac", "ogg", "m4a", "wma", "ape"},
    4: {"mp4", "mkv", "avi", "mov", "wmv", "flv", "webm", "ts", "m4v"},
    5: {"zip", "rar", "7z", "tar", "gz", "bz2", "xz", "iso"},
    6: {"exe", "apk", "dmg", "ipa", "msi", "deb", "rpm"},
    7: {"epub", "mobi", "azw", "azw3", "pdf", "txt"},
}


def _extension(name: str) -> str:
    base = name.rsplit("/", 1)[-1]
    if "." not in base:
        return ""
    return base.rsplit(".", 1)[-1].lower()


def _human_size(value: int | float) -> str:
    size = float(value)
    for unit in ("B", "KB", "MB", "GB", "TB", "PB"):
        if size < 1024 or unit == "PB":
            if unit == "B":
                return f"{int(size)} B"
            return f"{size:.2f} {unit}"
        size /= 1024.0
    return f"{size:.2f} PB"  # pragma: no cover - unreachable


def _format_time(timestamp: int) -> str:
    return datetime.fromtimestamp(timestamp, tz=UTC).strftime(
        "%Y-%m-%d %H:%M:%S"
    )


def _split_csv(value: str) -> list[str]:
    return [part.strip() for part in (value or "").split(",") if part.strip()]


def _first(query: dict[str, list[str]], name: str, default: str = "") -> str:
    values = query.get(name)
    if not values:
        return default
    return values[0]


def _first_int(query: dict[str, list[str]], name: str, default: int) -> int:
    raw = _first(query, name, "")
    if raw == "":
        return default
    try:
        return int(raw)
    except (TypeError, ValueError):
        return default


def _query_simple(query: dict[str, list[str]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, values in query.items():
        if len(values) == 1:
            result[key] = values[0]
        else:
            result[key] = list(values)
    return result


def _multipart_boundary(content_type: str) -> str | None:
    match = re.search(r'boundary=(?:"([^"]+)"|([^;]+))', content_type, re.IGNORECASE)
    if not match:
        return None
    return (match.group(1) or match.group(2) or "").strip()


def _parse_multipart_body(body: bytes, boundary: str) -> dict[str, str]:
    """Minimal RFC 7578 parser (``cgi`` was removed in Python 3.13)."""

    fields: dict[str, str] = {}
    delimiter = b"--" + boundary.encode("latin-1")
    for chunk in body.split(delimiter)[1:]:
        if chunk.startswith(b"--"):
            break
        if chunk.startswith(b"\r\n"):
            chunk = chunk[2:]
        elif chunk.startswith(b"\n"):
            chunk = chunk[1:]
        if chunk.endswith(b"\r\n"):
            chunk = chunk[:-2]
        elif chunk.endswith(b"\n"):
            chunk = chunk[:-1]
        header_blob, separator, value = chunk.partition(b"\r\n\r\n")
        if not separator:
            header_blob, separator, value = chunk.partition(b"\n\n")
        if not separator:
            continue
        name: str | None = None
        has_filename = False
        for line in header_blob.splitlines():
            if not line.lower().startswith(b"content-disposition:"):
                continue
            text = line.decode("latin-1")
            for attr, quoted, bare in _iter_disposition_attrs(text):
                if attr == "name":
                    name = quoted if quoted is not None else bare
                elif attr == "filename":
                    has_filename = True
        if name is None:
            continue
        if has_filename:
            # Upload payloads are not form fields in the 115 API; fall back to
            # a lossy decode so callers still see something useful.
            fields[name] = value.decode("utf-8", "replace")
        else:
            fields[name] = value.decode("utf-8", "replace")
    return fields


_DISPOSITION_ATTR_RE = re.compile(
    r"""(?P<name>[A-Za-z0-9_-]+)\s*=\s*(?:"(?P<quoted>[^"]*)"|(?P<bare>[^;]*))"""
)


def _iter_disposition_attrs(text: str) -> list[tuple[str, str | None, str]]:
    result: list[tuple[str, str | None, str]] = []
    for match in _DISPOSITION_ATTR_RE.finditer(text):
        result.append(
            (
                match.group("name").lower(),
                match.group("quoted"),
                (match.group("bare") or "").strip(),
            )
        )
    return result


# ---------------------------------------------------------------------------
# HTTP plumbing
# ---------------------------------------------------------------------------


class _FakeHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, server_address: tuple[str, int], owner: Fake115Server):
        self.owner = owner
        super().__init__(server_address, _FakeHandler)


class _FakeHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "Fake115/1.0"
    sys_version = ""

    # -- quiet -----------------------------------------------------------
    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return

    def do_GET(self) -> None:  # noqa: N802
        self._dispatch("GET")

    def do_POST(self) -> None:  # noqa: N802
        self._dispatch("POST")

    def do_PUT(self) -> None:  # noqa: N802
        self._dispatch("PUT")

    def do_DELETE(self) -> None:  # noqa: N802
        self._dispatch("DELETE")

    def do_HEAD(self) -> None:  # noqa: N802
        self._dispatch("HEAD")

    # -- request body ----------------------------------------------------
    def _read_body(self) -> bytes:
        transfer_encoding = (self.headers.get("Transfer-Encoding") or "").lower()
        if "chunked" in transfer_encoding:
            return self._read_chunked()
        if transfer_encoding:
            raise _LengthRequired()
        raw_length = self.headers.get("Content-Length")
        if raw_length is None:
            return b""
        try:
            length = int(raw_length)
        except (TypeError, ValueError) as exc:
            raise _BadRequest() from exc
        if length < 0:
            raise _BadRequest()
        if length > self.server.owner.config.max_body_bytes:
            raise _PayloadTooLarge()
        chunks: list[bytes] = []
        remaining = length
        while remaining > 0:
            chunk = self.rfile.read(min(65536, remaining))
            if not chunk:
                raise _BadRequest()
            chunks.append(chunk)
            remaining -= len(chunk)
        return b"".join(chunks)

    def _read_chunked(self) -> bytes:
        chunks: list[bytes] = []
        total = 0
        limit = self.server.owner.config.max_body_bytes
        while True:
            line = self.rfile.readline(65536)
            if not line:
                break
            try:
                size = int(line.split(b";", 1)[0].strip(), 16)
            except ValueError as exc:
                raise _BadRequest() from exc
            if size == 0:
                while True:
                    trailer = self.rfile.readline(65536)
                    if trailer in (b"\r\n", b"\n", b""):
                        break
                break
            total += size
            if total > limit:
                raise _PayloadTooLarge()
            chunk = self.rfile.read(size)
            if len(chunk) != size:
                raise _BadRequest()
            chunks.append(chunk)
            self.rfile.read(2)
        return b"".join(chunks)

    # -- dispatch --------------------------------------------------------
    def _dispatch(self, method: str) -> None:
        self._responded = False
        self._drop = False
        try:
            body = self._read_body()
        except _PayloadTooLarge:
            self._send_json(
                {"state": False, "code": 413, "message": "request body too large"},
                413,
            )
            return
        except _LengthRequired:
            self._send_json(
                {"state": False, "code": 411, "message": "Content-Length required"},
                411,
            )
            return
        except _BadRequest:
            self._send_json(
                {"state": False, "code": 400, "message": "malformed request body"},
                400,
            )
            return
        try:
            self.server.owner._handle(self, method, body)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True
            return
        except Exception:  # pragma: no cover - defensive
            if not self._responded:
                try:
                    self._send_json(
                        {"state": False, "code": 500, "message": "fake115 internal error"},
                        500,
                    )
                except Exception:
                    self.close_connection = True
        if getattr(self, "_drop", False):
            with contextlib.suppress(Exception):
                self.wfile.flush()
            with contextlib.suppress(Exception):
                self.connection.close()
            self.close_connection = True

    # -- response helpers ------------------------------------------------
    def _send_bytes(
        self,
        data: bytes,
        *,
        status: int = 200,
        content_type: str = "application/octet-stream",
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        for name, value in (extra_headers or {}).items():
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if data:
            self.wfile.write(data)
        self._responded = True

    def _send_json(self, payload: Any, status: int = 200) -> None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self._send_bytes(
            data,
            status=status,
            content_type="application/json; charset=utf-8",
        )

    def _send_xml(self, text: str, status: int = 200) -> None:
        self._send_bytes(
            text.encode("utf-8"),
            status=status,
            content_type="application/xml; charset=utf-8",
        )

    def _send_redirect(self, location: str) -> None:
        self.send_response(302)
        self.send_header("Location", location)
        self.send_header("Content-Length", "0")
        self.end_headers()
        self._responded = True

    def _send_no_content(self) -> None:
        self.send_response(204)
        self.send_header("Content-Length", "0")
        self.end_headers()
        self._responded = True


# ---------------------------------------------------------------------------
# Public fake server
# ---------------------------------------------------------------------------


class Fake115Server:
    """Threaded in-process fake of 115 Open API + Aliyun OSS upload endpoints."""

    def __init__(self, config: Fake115Config | None = None) -> None:
        self.config = config or Fake115Config()
        if self.config.deletion_mode not in ("immediate", "delayed", "manual"):
            raise ValueError(
                "deletion_mode must be one of immediate, delayed, manual"
            )
        self._lock = threading.RLock()
        self._httpd: _FakeHTTPServer | None = None
        self._thread: threading.Thread | None = None
        self._base_url: str | None = None

        self._nodes: dict[str, _Node] = {}
        self._blobs: dict[str, bytes] = {}
        self._sessions: dict[str, _UploadSession] = {}
        self._object_index: dict[tuple[str, str], str] = {}
        self._multipart: dict[str, _MultipartUpload] = {}
        self._sign_challenges: dict[str, tuple[str, int, int]] = {}
        self._auth_codes: dict[str, dict[str, Any]] = {}
        self._requests: list[dict[str, Any]] = []

        self._next_file_id = int(self.config.first_file_id)
        self._next_folder_id = int(self.config.first_folder_id)
        self._pick_seq = 0
        self._seq = 0

        self._access_token = self.config.access_token
        self._refresh_token = self.config.refresh_token
        self._access_status = "active"  # active | expired | superseded
        self._superseded_access: set[str] = set()
        self._previous_refresh: set[str] = set()
        self._last_refresh_at: float | None = None
        self._refresh_terminal_code: int | None = None
        self._refresh_terminal_hits = 0
        self._token_seq = 1

        # fault injection
        self._fail_parts_remaining = 0
        self._fail_parts_status = 500
        self._drop_complete = False
        self._visibility_delay = 0.0
        self._request_faults: list[dict[str, Any]] = []
        self._reject_next_sign = False

    # -- lifecycle -------------------------------------------------------
    def start(self) -> str:
        with self._lock:
            if self._httpd is not None and self._base_url is not None:
                return self._base_url
            httpd = _FakeHTTPServer(("127.0.0.1", 0), self)
            host, port = httpd.server_address[:2]
            self._httpd = httpd
            self._base_url = f"http://{host}:{port}"
            thread = threading.Thread(
                target=httpd.serve_forever,
                kwargs={"poll_interval": 0.01},
                name="fake115-server",
                daemon=True,
            )
            self._thread = thread
            thread.start()
            return self._base_url

    def stop(self) -> None:
        with self._lock:
            httpd = self._httpd
            thread = self._thread
            self._httpd = None
            self._thread = None
        if httpd is not None:
            httpd.shutdown()
            httpd.server_close()
        if thread is not None:
            thread.join(timeout=5.0)

    @property
    def base_url(self) -> str:
        if self._base_url is None:
            raise RuntimeError("Fake115Server has not been started")
        return self._base_url

    # -- OAuth / token helpers ------------------------------------------
    def issue_authorization_code(self, *, redirect_uri: str | None = None) -> str:
        with self._lock:
            return self._issue_code(redirect_uri or self.config.redirect_uri)

    def current_tokens(self) -> tuple[str, str]:
        with self._lock:
            return self._access_token, self._refresh_token

    def expire_access_token(self) -> None:
        with self._lock:
            if self._access_status == "active":
                self._access_status = "expired"

    def invalidate_refresh_token(self, code: int = 40140119) -> None:
        with self._lock:
            self._refresh_terminal_code = int(code)
            self._refresh_terminal_hits = 0

    # -- content / drive helpers ----------------------------------------
    def seed_blob(self, sha1: str, data: bytes) -> None:
        with self._lock:
            self._blobs[sha1.strip().upper()] = bytes(data)

    def add_folder(self, name: str, parent_id: str = "0") -> str:
        with self._lock:
            self._require_folder(parent_id)
            return self._new_node(
                parent_id=parent_id,
                name=name,
                is_file=False,
                size=0,
                sha1="",
            ).file_id

    def add_file(self, name: str, data: bytes, parent_id: str = "0") -> str:
        with self._lock:
            self._require_folder(parent_id)
            payload = bytes(data)
            digest = hashlib.sha1(payload).hexdigest().upper()
            self._blobs[digest] = payload
            return self._new_node(
                parent_id=parent_id,
                name=name,
                is_file=True,
                size=len(payload),
                sha1=digest,
            ).file_id

    def get_nodes(self, include_deleted: bool = False) -> list[dict[str, Any]]:
        with self._lock:
            nodes = sorted(self._nodes.values(), key=lambda node: node.seq)
            return [
                self._node_dict(node)
                for node in nodes
                if include_deleted or not node.deleted
            ]

    def get_node(self, file_id: str) -> dict[str, Any] | None:
        with self._lock:
            node = self._nodes.get(str(file_id))
            if node is None or node.deleted:
                return None
            return self._node_dict(node)

    def list_children(self, parent_id: str) -> list[dict[str, Any]]:
        with self._lock:
            return [
                self._node_dict(node)
                for node in sorted(
                    self._nodes.values(), key=lambda item: item.seq
                )
                if node.parent_id == str(parent_id) and not node.deleted
            ]

    def apply_pending_deletions(self) -> None:
        with self._lock:
            for node in self._nodes.values():
                if not node.deleted and node.pending_delete is not None:
                    self._mark_deleted(node)

    # -- fault injection ------------------------------------------------
    def fail_next_upload_parts(self, count: int, status: int = 500) -> None:
        with self._lock:
            self._fail_parts_remaining = max(0, int(count))
            self._fail_parts_status = int(status)

    def drop_next_complete_response(self, enabled: bool = True) -> None:
        with self._lock:
            self._drop_complete = bool(enabled)

    def delay_file_visibility(self, seconds: float) -> None:
        with self._lock:
            self._visibility_delay = max(0.0, float(seconds))

    def fail_next_requests(
        self,
        count: int,
        status: int = 503,
        path_contains: str | None = None,
    ) -> None:
        with self._lock:
            self._request_faults.append(
                {
                    "remaining": max(0, int(count)),
                    "status": int(status),
                    "path_contains": path_contains,
                }
            )

    def reject_next_sign(self, enabled: bool = True) -> None:
        with self._lock:
            self._reject_next_sign = bool(enabled)

    def clear_faults(self) -> None:
        with self._lock:
            self._fail_parts_remaining = 0
            self._fail_parts_status = 500
            self._drop_complete = False
            self._visibility_delay = 0.0
            self._request_faults.clear()
            self._reject_next_sign = False
            for node in self._nodes.values():
                node.visible_at = 0.0

    # -- inspection ------------------------------------------------------
    def requests(self) -> list[dict[str, Any]]:
        with self._lock:
            return [
                {
                    "method": record["method"],
                    "path": record["path"],
                    "headers": dict(record["headers"]),
                    "form": dict(record["form"]),
                    "query": dict(record["query"]),
                    "body_len": record["body_len"],
                }
                for record in self._requests
            ]

    def upload_sessions(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            result: dict[str, dict[str, Any]] = {}
            for pick_code, session in self._sessions.items():
                result[pick_code] = {
                    "pick_code": session.pick_code,
                    "file_name": session.file_name,
                    "file_size": session.file_size,
                    "sha1": session.sha1,
                    "target": session.target,
                    "bucket": session.bucket,
                    "object": session.object_key,
                    "status": session.status,
                    "upload_id": session.upload_id,
                    "file_id": session.file_id,
                }
            return result

    # ==================================================================
    # Internal helpers: tokens
    # ==================================================================
    def _issue_code(self, redirect_uri: str) -> str:
        code = "auth-code-" + secrets.token_hex(8)
        self._auth_codes[code] = {
            "redirect_uri": redirect_uri,
            "created": time.monotonic(),
        }
        return code

    def _issue_tokens(self) -> tuple[str, str]:
        self._token_seq += 1
        access = f"access-{secrets.token_hex(16)}"
        refresh = f"refresh-{secrets.token_hex(16)}"
        self._superseded_access.add(self._access_token)
        self._access_token = access
        self._access_status = "active"
        if self._refresh_token != refresh:
            self._previous_refresh.add(self._refresh_token)
        self._refresh_token = refresh
        # A successful (re-)authorization clears the terminal refresh-token
        # state: the docs only mark the *old* token as permanently invalid.
        self._refresh_terminal_code = None
        self._refresh_terminal_hits = 0
        return access, refresh

    def _check_bearer(self, headers: Any) -> tuple[bool, int, str]:
        raw = oss.header_get(headers, "Authorization").strip()
        if not raw.lower().startswith("bearer "):
            return False, 40140125, "access_token 无效"
        token = raw[7:].strip()
        if token == self._access_token:
            if self._access_status == "active":
                return True, 0, ""
            if self._access_status == "expired":
                return False, 40140125, "access_token expired"
            return False, 40140126, "access_token superseded"
        if token in self._superseded_access:
            return False, 40140126, "access_token superseded"
        return False, 40140125, "access_token 无效"

    # ==================================================================
    # Internal helpers: nodes / paths
    # ==================================================================
    def _new_pick_code(self) -> str:
        self._pick_seq += 1
        return f"pc{self._pick_seq:012d}"

    def _alloc_id(self, is_file: bool) -> str:
        if is_file:
            candidate = self._next_file_id
            self._next_file_id += 1
        else:
            candidate = self._next_folder_id
            self._next_folder_id += 1
        while str(candidate) in self._nodes:
            candidate += 1
        if is_file:
            self._next_file_id = max(self._next_file_id, candidate + 1)
        else:
            self._next_folder_id = max(self._next_folder_id, candidate + 1)
        return str(candidate)

    def _new_node(
        self,
        *,
        parent_id: str,
        name: str,
        is_file: bool,
        size: int,
        sha1: str,
        pick_code: str | None = None,
    ) -> _Node:
        now = int(time.time())
        node = _Node(
            file_id=self._alloc_id(is_file),
            parent_id=str(parent_id),
            name=name,
            is_file=is_file,
            size=int(size),
            sha1=(sha1 or "").upper(),
            pick_code=pick_code or self._new_pick_code(),
            seq=self._seq,
            created_at=now,
            updated_at=now,
        )
        self._seq += 1
        self._nodes[node.file_id] = node
        return node

    def _require_folder(self, parent_id: str) -> None:
        if parent_id == "0":
            return
        node = self._nodes.get(str(parent_id))
        if node is None or node.deleted or node.is_file:
            raise ValueError(f"parent folder {parent_id!r} does not exist")

    def _active_node(self, file_id: str) -> _Node | None:
        node = self._nodes.get(str(file_id))
        if node is None or node.deleted:
            return None
        return node

    def _is_folder(self, file_id: str) -> bool:
        if file_id == "0":
            return True
        node = self._active_node(file_id)
        return node is not None and not node.is_file

    def _children_of(self, parent_id: str) -> list[_Node]:
        return [
            node
            for node in self._nodes.values()
            if node.parent_id == str(parent_id) and not node.deleted
        ]

    def _is_descendant(self, candidate_id: str, ancestor_id: str) -> bool:
        current = self._nodes.get(str(candidate_id))
        seen: set[str] = set()
        while current is not None and current.file_id not in seen:
            if current.parent_id == str(ancestor_id):
                return True
            seen.add(current.file_id)
            current = self._nodes.get(current.parent_id)
        return False

    def _mark_deleted(self, node: _Node) -> None:
        node.deleted = True
        node.area = "7"
        node.pending_delete = None
        node.delete_at = None
        node.updated_at = int(time.time())

    def _mark_pending(self, node: _Node, mode: str) -> None:
        node.pending_delete = mode
        if mode == "delayed":
            node.delete_at = time.monotonic() + self.config.deletion_delay_seconds
            if self.config.deletion_delay_seconds <= 0:
                self._mark_deleted(node)
        else:
            node.delete_at = None

    def _apply_due_deletions_locked(self) -> None:
        now = time.monotonic()
        for node in self._nodes.values():
            if node.deleted or node.pending_delete != "delayed":
                continue
            if node.delete_at is not None and node.delete_at <= now:
                self._mark_deleted(node)

    def _node_dict(self, node: _Node) -> dict[str, Any]:
        return {
            "file_id": node.file_id,
            "parent_id": node.parent_id,
            "file_name": node.name,
            # convenient aliases for inspection helpers
            "name": node.name,
            "file_category": "1" if node.is_file else "0",
            "is_file": node.is_file,
            "is_folder": not node.is_file,
            "size": node.size,
            "sha1": node.sha1,
            "pick_code": node.pick_code,
            "star": 1 if node.star else 0,
            "area": node.area,
            "deleted": node.deleted,
            "create_time": node.created_at,
            "update_time": node.updated_at,
            "upload_time": node.created_at,
            "pending_delete": node.pending_delete,
        }

    def _folder_stats(self, folder_id: str) -> tuple[int, int, int]:
        file_count = 0
        total_size = 0
        folder_count = 0
        stack = [str(folder_id)]
        seen: set[str] = set()
        while stack:
            current = stack.pop()
            if current in seen:
                continue
            seen.add(current)
            for child in self._children_of(current):
                if child.is_file:
                    file_count += 1
                    total_size += child.size
                else:
                    folder_count += 1
                    stack.append(child.file_id)
        return file_count, total_size, folder_count

    def _info_paths(self, node: _Node) -> list[dict[str, Any]]:
        ancestors: list[_Node] = []
        current = self._nodes.get(node.parent_id)
        seen: set[str] = set()
        while current is not None and current.file_id not in seen:
            seen.add(current.file_id)
            ancestors.append(current)
            current = self._nodes.get(current.parent_id)
        ancestors.reverse()
        paths = [
            {"file_id": item.file_id, "file_name": item.name, "iss": 0}
            for item in ancestors
        ]
        # The root participates in the path tree (115 reports file_id "0").
        # Clients that derive ``parent_id`` from ``paths[-1]`` then resolve
        # root-level items to "0" instead of an empty string.
        if not paths or paths[0]["file_id"] != "0":
            paths.insert(0, {"file_id": "0", "file_name": "根目录", "iss": 0})
        return paths

    def _tree_path(self, folder_id: str) -> list[dict[str, Any]]:
        if folder_id == "0":
            return []
        node = self._active_node(folder_id)
        if node is None:
            return []
        chain: list[_Node] = []
        seen: set[str] = set()
        while node is not None and node.file_id not in seen:
            seen.add(node.file_id)
            chain.append(node)
            if node.parent_id == "0":
                break
            node = self._nodes.get(node.parent_id)
        chain.reverse()
        return [
            {
                "name": item.name,
                "aid": 1,
                "cid": int(item.file_id) if item.file_id.isdigit() else 0,
                "pid": int(item.parent_id) if item.parent_id.isdigit() else 0,
                "isp": 0,
                "p_cid": "",
                "fv": "",
            }
            for item in chain
        ]

    def _resolve_path(self, path: str) -> _Node | None:
        text = (path or "").strip()
        if not text:
            return None
        separator = ">" if (">" in text and "/" not in text) else "/"
        if text.startswith(separator):
            text = text[len(separator) :]
        parts = [part for part in text.split(separator) if part]
        if not parts:
            return None
        parent_id = "0"
        node: _Node | None = None
        for part in parts:
            node = next(
                (child for child in self._children_of(parent_id) if child.name == part),
                None,
            )
            if node is None:
                return None
            parent_id = node.file_id
        return node

    def _is_visible(self, node: _Node) -> bool:
        return node.visible_at <= time.monotonic()

    # ==================================================================
    # Request dispatch
    # ==================================================================
    def _handle(self, handler: _FakeHandler, method: str, body: bytes) -> None:
        parsed = urlsplit(handler.path)
        raw_path = parsed.path
        path = raw_path.rstrip("/") or "/"
        query = parse_qs(parsed.query, keep_blank_values=True)
        with self._lock:
            self._apply_due_deletions_locked()
            form: dict[str, str] = {}
            if path.startswith("/open/") and method in ("POST", "PUT", "PATCH"):
                form = self._parse_form(handler.headers, body)
            self._requests.append(
                {
                    "method": method,
                    "path": raw_path,
                    "headers": dict(handler.headers.items()),
                    "form": dict(form),
                    "query": _query_simple(query),
                    "body_len": len(body),
                }
            )
            if self._apply_request_fault(handler, path):
                return
            if path.startswith("/open/"):
                self._handle_open(handler, method, path, query, form)
            elif path.startswith("/dl/"):
                self._handle_download(handler, path, query)
            else:
                self._handle_oss(handler, method, raw_path, query, body)

    def _apply_request_fault(self, handler: _FakeHandler, path: str) -> bool:
        if any(rule["remaining"] <= 0 for rule in self._request_faults):
            self._request_faults = [
                rule for rule in self._request_faults if rule["remaining"] > 0
            ]
        for rule in self._request_faults:
            if rule["remaining"] <= 0:
                continue
            path_contains = rule["path_contains"]
            # ``handler.path`` includes the query string, so callers can filter
            # on either the route or a query fragment.
            if path_contains is not None and path_contains not in handler.path:
                continue
            rule["remaining"] -= 1
            self._request_faults = [
                item for item in self._request_faults if item["remaining"] > 0
            ]
            if path.startswith("/open/") or path.startswith("/dl/"):
                handler._send_json(
                    {
                        "state": False,
                        "code": rule["status"],
                        "message": "injected failure",
                    },
                    rule["status"],
                )
            else:
                handler._send_xml(
                    oss.error_xml("ServiceUnavailable", "injected failure"),
                    rule["status"],
                )
            return True
        return False

    def _parse_form(self, headers: Any, body: bytes) -> dict[str, str]:
        if not body:
            return {}
        content_type = (oss.header_get(headers, "Content-Type") or "").strip()
        lower = content_type.lower()
        if lower.startswith("multipart/form-data"):
            boundary = _multipart_boundary(content_type)
            if not boundary:
                return {}
            return _parse_multipart_body(body, boundary)
        try:
            text = body.decode("utf-8", "replace")
        except Exception:  # pragma: no cover - defensive
            return {}
        parsed = parse_qs(text, keep_blank_values=True)
        return {key: (values[-1] if values else "") for key, values in parsed.items()}

    # ==================================================================
    # 115 Open API
    # ==================================================================
    _PUBLIC_OPEN = {
        "/open/authorize",
        "/open/authCodeToToken",
        "/open/refreshToken",
    }

    def _handle_open(
        self,
        handler: _FakeHandler,
        method: str,
        path: str,
        query: dict[str, list[str]],
        form: dict[str, str],
    ) -> None:
        if path not in self._PUBLIC_OPEN:
            ok, code, message = self._check_bearer(handler.headers)
            if not ok:
                handler._send_json(
                    {"state": False, "code": code, "message": message}
                )
                return

        if path == "/open/authorize" and method == "GET":
            self._open_authorize(handler, query)
        elif path == "/open/authCodeToToken" and method == "POST":
            self._open_auth_code_to_token(handler, form)
        elif path == "/open/refreshToken" and method == "POST":
            self._open_refresh_token(handler, form)
        elif path == "/open/user/info" and method == "GET":
            self._open_user_info(handler)
        elif path == "/open/ufile/files" and method == "GET":
            self._open_files(handler, query)
        elif path == "/open/folder/get_info" and method in ("GET", "POST"):
            self._open_folder_get_info(handler, method, query, form)
        elif path == "/open/folder/add" and method == "POST":
            self._open_folder_add(handler, form)
        elif path == "/open/ufile/update" and method == "POST":
            self._open_file_update(handler, form)
        elif path == "/open/ufile/delete" and method == "POST":
            self._open_delete(handler, form)
        elif path == "/open/ufile/move" and method == "POST":
            self._open_move(handler, form)
        elif path == "/open/ufile/copy" and method == "POST":
            self._open_copy(handler, form)
        elif path == "/open/ufile/search" and method == "GET":
            self._open_search(handler, query)
        elif path == "/open/ufile/downurl" and method == "POST":
            self._open_downurl(handler, form)
        elif path == "/open/upload/init" and method == "POST":
            self._open_upload_init(handler, form)
        elif path == "/open/upload/resume" and method == "POST":
            self._open_upload_resume(handler, form)
        elif path == "/open/upload/get_token" and method == "GET":
            self._open_upload_get_token(handler)
        else:
            handler._send_json(
                {"state": False, "code": 404, "message": "unknown endpoint"},
                404,
            )

    @staticmethod
    def _ok(data: Any) -> dict[str, Any]:
        return {"state": True, "code": 0, "message": "", "data": data}

    @staticmethod
    def _fail(code: int, message: str) -> dict[str, Any]:
        return {"state": False, "code": int(code), "message": message}

    # -- OAuth -----------------------------------------------------------
    def _open_authorize(
        self, handler: _FakeHandler, query: dict[str, list[str]]
    ) -> None:
        client_id = _first(query, "client_id")
        redirect_uri = _first(query, "redirect_uri")
        response_type = _first(query, "response_type")
        state = _first(query, "state")
        if not client_id or not redirect_uri or not response_type:
            handler._send_json(
                {
                    "state": 0,
                    "code": 40100000,
                    "data": {},
                    "message": "参数缺失",
                }
            )
            return
        if client_id != self.config.app_id:
            handler._send_json(
                {
                    "state": 0,
                    "code": 40140100,
                    "data": {},
                    "message": "client_id 错误",
                }
            )
            return
        if response_type != "code":
            handler._send_json(
                {
                    "state": 0,
                    "code": 40140127,
                    "data": {},
                    "message": "response_type 错误",
                }
            )
            return
        if redirect_uri != self.config.redirect_uri:
            handler._send_json(
                {
                    "state": 0,
                    "code": 40140136,
                    "data": {},
                    "message": "redirect_uri 验证失败",
                }
            )
            return
        code = self._issue_code(redirect_uri)
        separator = "&" if urlsplit(redirect_uri).query else "?"
        location = redirect_uri + separator + urlencode({"code": code, "state": state})
        handler._send_redirect(location)

    def _open_auth_code_to_token(
        self, handler: _FakeHandler, form: dict[str, str]
    ) -> None:
        required = ("client_id", "client_secret", "code", "redirect_uri", "grant_type")
        if any(not form.get(name) for name in required):
            handler._send_json(
                {
                    "state": 0,
                    "code": 40100000,
                    "data": {},
                    "message": "参数缺失",
                }
            )
            return
        if form["client_id"] != self.config.app_id:
            handler._send_json(
                {
                    "state": 0,
                    "code": 40140100,
                    "data": {},
                    "message": "client_id 错误",
                }
            )
            return
        if form["client_secret"] != self.config.app_secret:
            handler._send_json(
                {
                    "state": 0,
                    "code": 40140111,
                    "data": {},
                    "message": "AppSecret 错误",
                }
            )
            return
        if form["grant_type"] != "authorization_code":
            handler._send_json(
                {
                    "state": 0,
                    "code": 40140132,
                    "data": {},
                    "message": "grant_type 错误",
                }
            )
            return
        record = self._auth_codes.get(form["code"])
        if record is None:
            handler._send_json(
                {
                    "state": 0,
                    "code": 40140134,
                    "data": {},
                    "message": "授权码 code 验证失败",
                }
            )
            return
        if record["redirect_uri"] != form["redirect_uri"]:
            handler._send_json(
                {
                    "state": 0,
                    "code": 40140136,
                    "data": {},
                    "message": "redirect_uri 验证失败",
                }
            )
            return
        if time.monotonic() - record["created"] > 600:
            self._auth_codes.pop(form["code"], None)
            handler._send_json(
                {
                    "state": 0,
                    "code": 40140134,
                    "data": {},
                    "message": "授权码 code 验证失败",
                }
            )
            return
        self._auth_codes.pop(form["code"], None)
        access, refresh = self._issue_tokens()
        handler._send_json(
            {
                "state": 1,
                "code": 0,
                "message": "",
                "data": {
                    "access_token": access,
                    "refresh_token": refresh,
                    "expires_in": 7200,
                },
            }
        )

    def _open_refresh_token(
        self, handler: _FakeHandler, form: dict[str, str]
    ) -> None:
        refresh_token = (form.get("refresh_token") or "").strip()
        if not refresh_token:
            handler._send_json(
                {
                    "state": 0,
                    "code": 40100000,
                    "data": {},
                    "message": "参数缺失",
                }
            )
            return
        if self._refresh_terminal_code is not None:
            self._refresh_terminal_hits += 1
            if self._refresh_terminal_hits >= 2:
                code = 40140137
                message = "refresh_token 已失效，请停止重试并重新授权"
            else:
                code = self._refresh_terminal_code
                message = "refresh_token 无效"
            handler._send_json(
                {"state": 0, "code": code, "data": {}, "message": message}
            )
            return
        if refresh_token != self._refresh_token:
            handler._send_json(
                {
                    "state": 0,
                    "code": 40140120,
                    "data": {},
                    "message": "refresh_token 检验失败",
                }
            )
            return
        now = time.monotonic()
        if (
            self._last_refresh_at is not None
            and now - self._last_refresh_at
            < self.config.refresh_min_interval_seconds
        ):
            handler._send_json(
                {
                    "state": 0,
                    "code": 40140117,
                    "data": {},
                    "message": "access_token 刷新太频繁",
                }
            )
            return
        access, refresh = self._issue_tokens()
        self._last_refresh_at = now
        handler._send_json(
            {
                "state": 1,
                "code": 0,
                "message": "",
                "data": {
                    "access_token": access,
                    "refresh_token": refresh,
                    "expires_in": 7200,
                },
            }
        )

    # -- user info -------------------------------------------------------
    def _open_user_info(self, handler: _FakeHandler) -> None:
        used = sum(
            node.size
            for node in self._nodes.values()
            if node.is_file and not node.deleted
        )
        total = self.config.storage_total_bytes
        remain = max(0, total - used)
        data = {
            "user_id": self.config.user_id,
            "user_name": self.config.user_name,
            "user_face_s": "",
            "user_face_m": "",
            "user_face_l": "",
            "rt_space_info": {
                "all_total": {"size": total, "size_format": _human_size(total)},
                "all_remain": {"size": remain, "size_format": _human_size(remain)},
                "all_use": {"size": used, "size_format": _human_size(used)},
            },
            "vip_info": {
                "expire": 0,
                "level_name": "原石会员",
                "tp_rights": {"is_tp_rights": 0, "tp_rights_time": 0},
            },
        }
        handler._send_json(self._ok(data))

    # -- file listing ----------------------------------------------------
    @staticmethod
    def _file_item(node: _Node) -> dict[str, Any]:
        return {
            "fid": node.file_id,
            "aid": "1",
            "pid": node.parent_id,
            "fc": "1" if node.is_file else "0",
            "fn": node.name,
            "fco": "",
            "ism": "1" if node.star else "0",
            "isp": 0,
            "pc": node.pick_code,
            "upt": node.updated_at,
            "uet": node.updated_at,
            "uppt": node.created_at,
            "cm": 0,
            "fdesc": "",
            "ispl": 0,
            "fl": [],
            "sha1": node.sha1,
            "fs": node.size,
            "fta": "1",
            "ico": _extension(node.name) if node.is_file else "",
            "fatr": "",
            "isv": 0,
            "def": 0,
            "def2": 0,
            "play_long": 0,
            "v_img": "",
            "thumb": "",
            "uo": "",
        }

    def _open_files(
        self, handler: _FakeHandler, query: dict[str, list[str]]
    ) -> None:
        cid = _first(query, "cid", "0") or "0"
        if cid != "0":
            parent = self._active_node(cid)
            if parent is None or parent.is_file:
                handler._send_json(self._fail(20004, "文件不存在"))
                return
        nodes = [
            node for node in self._children_of(cid) if self._is_visible(node)
        ]
        show_dir = _first_int(query, "show_dir", 0) == 1
        stdir = _first_int(query, "stdir", 0) == 1
        star_only = _first_int(query, "star", 0) == 1
        type_filter = _first_int(query, "type", 0)
        suffix = (_first(query, "suffix", "") or "").lower().lstrip(".")
        if star_only:
            nodes = [node for node in nodes if node.star]
        if suffix:
            nodes = [
                node
                for node in nodes
                if node.is_file and _extension(node.name) == suffix
            ]
        if type_filter:
            allowed = _FILE_TYPE_SUFFIXES.get(type_filter, set())
            filtered: list[_Node] = []
            for node in nodes:
                is_allowed_file = (
                    node.is_file and _extension(node.name) in allowed
                )
                if is_allowed_file or (
                    not node.is_file and (show_dir or stdir)
                ):
                    filtered.append(node)
            nodes = filtered
        order = _first(query, "o", "user_ptime") or "user_ptime"
        ascending = _first_int(query, "asc", 0) == 1
        if order == "file_name":
            key = lambda node: node.name  # noqa: E731
        elif order == "file_size":
            key = lambda node: node.size  # noqa: E731
        elif order in ("user_utime", "upt", "uet"):
            key = lambda node: node.updated_at  # noqa: E731
        elif order == "file_type":
            key = lambda node: (_extension(node.name), node.name)  # noqa: E731
        else:
            key = lambda node: node.seq  # noqa: E731
        nodes.sort(key=key, reverse=not ascending)
        limit = _first_int(query, "limit", 20)
        if limit <= 0:
            limit = 20
        limit = min(limit, self.config.page_limit_max)
        offset = max(0, _first_int(query, "offset", 0))
        selected = nodes[offset : offset + limit]
        payload = {
            "data": [self._file_item(node) for node in selected],
            "count": len(nodes),
            "sys_count": 0,
            "offset": offset,
            "limit": limit,
            "aid": "1",
            "cid": int(cid) if cid.isdigit() else 0,
            "is_asc": 1 if ascending else 0,
            "min_size": 0,
            "max_size": 0,
            "sys_dir": "",
            "hide_data": "",
            "record_open_time": "",
            "star": 1 if star_only else 0,
            "type": type_filter,
            "suffix": suffix,
            "path": self._tree_path(cid),
            "cur": _first_int(query, "cur", 0),
            "stdir": 1 if stdir else 0,
            "fields": "",
            "order": order,
            "state": True,
            "code": 0,
            "message": "",
        }
        handler._send_json(payload)

    # -- get_info --------------------------------------------------------
    def _info_data(self, node: _Node) -> dict[str, Any]:
        if node.is_file:
            file_count = 0
            total_size = node.size
            folder_count = 0
            sha1 = node.sha1
        else:
            file_count, total_size, folder_count = self._folder_stats(node.file_id)
            sha1 = ""
        return {
            "count": file_count,
            "size": _human_size(total_size),
            "size_byte": total_size,
            "folder_count": folder_count,
            "play_long": 0,
            "show_play_long": 0,
            "ptime": _format_time(node.created_at),
            "utime": _format_time(node.updated_at),
            "file_name": node.name,
            "pick_code": node.pick_code,
            "sha1": sha1,
            "file_id": node.file_id,
            "is_mark": "1" if node.star else "0",
            "open_time": 0,
            "file_category": "1" if node.is_file else "0",
            "paths": self._info_paths(node),
        }

    def _open_folder_get_info(
        self,
        handler: _FakeHandler,
        method: str,
        query: dict[str, list[str]],
        form: dict[str, str],
    ) -> None:
        if method == "POST":
            path = form.get("path", "")
            if path:
                node = self._resolve_path(path)
            else:
                node = self._active_node(
                    form.get("file_id") or _first(query, "file_id")
                )
        else:
            node = self._active_node(_first(query, "file_id"))
        if node is None or not self._is_visible(node):
            handler._send_json(self._fail(20004, "文件不存在"))
            return
        handler._send_json(self._ok(self._info_data(node)))

    # -- folder / file mutations ----------------------------------------
    def _open_folder_add(
        self, handler: _FakeHandler, form: dict[str, str]
    ) -> None:
        parent_id = form.get("pid") or "0"
        name = form.get("file_name", "")
        if not name:
            handler._send_json(self._fail(40100000, "参数缺失"))
            return
        if not self._is_folder(parent_id):
            handler._send_json(self._fail(20009, "父目录不存在"))
            return
        if not self.config.allow_duplicate_folder_names and any(
            child.name == name for child in self._children_of(parent_id)
        ):
            handler._send_json(self._fail(20018, "同名文件已存在"))
            return
        node = self._new_node(
            parent_id=parent_id,
            name=name,
            is_file=False,
            size=0,
            sha1="",
        )
        handler._send_json(
            self._ok({"file_name": node.name, "file_id": node.file_id})
        )

    def _open_file_update(
        self, handler: _FakeHandler, form: dict[str, str]
    ) -> None:
        node = self._active_node(form.get("file_id", ""))
        if node is None:
            handler._send_json(self._fail(20004, "文件不存在"))
            return
        new_name = form.get("file_name")
        star_raw = form.get("star")
        if (new_name is None or new_name == "") and (star_raw is None or star_raw == ""):
            handler._send_json(self._fail(40100000, "参数缺失"))
            return
        if new_name:
            node.name = new_name
        if star_raw is not None and star_raw != "":
            node.star = star_raw.strip() in ("1", "true", "True")
        node.updated_at = int(time.time())
        handler._send_json(
            self._ok(
                {
                    "file_name": node.name,
                    "star": 1 if node.star else 0,
                }
            )
        )

    def _open_delete(
        self, handler: _FakeHandler, form: dict[str, str]
    ) -> None:
        ids = _split_csv(form.get("file_ids", ""))
        if not ids:
            handler._send_json(self._fail(40100000, "参数缺失"))
            return
        mode = self.config.deletion_mode
        for file_id in ids:
            node = self._nodes.get(file_id)
            if node is None or node.deleted:
                continue
            if mode == "immediate":
                self._mark_deleted(node)
            else:
                self._mark_pending(node, mode)
        handler._send_json(self._ok([]))

    def _open_move(
        self, handler: _FakeHandler, form: dict[str, str]
    ) -> None:
        ids = _split_csv(form.get("file_ids", ""))
        if not ids:
            handler._send_json(self._fail(40100000, "参数缺失"))
            return
        target = form.get("to_cid") or "0"
        if not self._is_folder(target):
            handler._send_json(self._fail(20009, "目标目录不存在或目标ID不是目录"))
            return
        for file_id in ids:
            node = self._active_node(file_id)
            if node is None:
                continue
            if not node.is_file and (
                target == node.file_id or self._is_descendant(target, node.file_id)
            ):
                handler._send_json(self._fail(20018, "目标目录不合法"))
                return
        for file_id in ids:
            node = self._active_node(file_id)
            if node is None:
                continue
            node.parent_id = target
            node.updated_at = int(time.time())
        handler._send_json(self._ok([]))

    def _copy_node(self, source: _Node, parent_id: str) -> _Node:
        if source.is_file:
            return self._new_node(
                parent_id=parent_id,
                name=source.name,
                is_file=True,
                size=source.size,
                sha1=source.sha1,
            )
        children = list(self._children_of(source.file_id))
        copied = self._new_node(
            parent_id=parent_id,
            name=source.name,
            is_file=False,
            size=0,
            sha1="",
        )
        for child in children:
            self._copy_node(child, copied.file_id)
        return copied

    def _open_copy(
        self, handler: _FakeHandler, form: dict[str, str]
    ) -> None:
        ids = _split_csv(form.get("file_id", "") or form.get("file_ids", ""))
        if not ids:
            handler._send_json(self._fail(40100000, "参数缺失"))
            return
        parent_id = form.get("pid") or "0"
        if not self._is_folder(parent_id):
            handler._send_json(self._fail(20009, "目标目录不存在或目标ID不是目录"))
            return
        sources: list[_Node] = []
        for file_id in ids:
            node = self._active_node(file_id)
            if node is None:
                handler._send_json(self._fail(20004, "文件不存在"))
                return
            sources.append(node)
        for source in sources:
            if not source.is_file and (
                parent_id == source.file_id
                or self._is_descendant(parent_id, source.file_id)
            ):
                handler._send_json(self._fail(20018, "目标目录不合法"))
                return
        if form.get("nodupli", "0").strip() == "1":
            existing = {child.name for child in self._children_of(parent_id)}
            if any(source.name in existing for source in sources):
                handler._send_json(self._fail(20018, "目标目录已存在同名文件"))
                return
        for source in sources:
            self._copy_node(source, parent_id)
        handler._send_json(self._ok([]))

    # -- search ----------------------------------------------------------
    @staticmethod
    def _search_item(node: _Node, user_id: int) -> dict[str, Any]:
        return {
            "file_id": node.file_id,
            "user_id": str(user_id),
            "sha1": node.sha1,
            "file_name": node.name,
            "file_size": str(node.size),
            "user_ptime": str(node.created_at),
            "user_utime": str(node.updated_at),
            "pick_code": node.pick_code,
            "parent_id": node.parent_id,
            "area_id": node.area,
            "is_private": 0,
            "file_category": "1" if node.is_file else "0",
            "ico": _extension(node.name) if node.is_file else "",
        }

    def _open_search(
        self, handler: _FakeHandler, query: dict[str, list[str]]
    ) -> None:
        search_value = _first(query, "search_value", "")
        file_label = _first(query, "file_label", "")
        if not search_value and not file_label:
            handler._send_json(self._fail(40100000, "参数缺失"))
            return
        limit = _first_int(query, "limit", 20)
        offset = max(0, _first_int(query, "offset", 0))
        if limit <= 0:
            limit = 20
        limit = min(limit, self.config.page_limit_max)
        if offset + limit > 10000:
            offset = 0
            limit = min(115, self.config.page_limit_max)
        cid = _first(query, "cid", "")
        fc_filter = _first_int(query, "fc", 0)
        candidates: list[_Node]
        if cid == "-1":
            candidates = []
        elif cid and cid != "0":
            candidates = list(self._children_of(cid))
        else:
            candidates = list(self._nodes.values())
        needle = search_value.casefold()
        matched: list[_Node] = []
        for node in candidates:
            if node.deleted:
                continue
            if not self._is_visible(node):
                continue
            if needle and needle not in node.name.casefold():
                continue
            if fc_filter == 1 and node.is_file:
                continue
            if fc_filter == 2 and not node.is_file:
                continue
            matched.append(node)
        matched.sort(key=lambda node: node.seq, reverse=True)
        selected = matched[offset : offset + limit]
        payload = {
            "count": len(matched),
            "data": [
                self._search_item(node, self.config.user_id) for node in selected
            ],
            "limit": limit,
            "offset": offset,
            "state": True,
            "message": "",
            "code": 0,
        }
        handler._send_json(payload)

    # -- downurl / download ---------------------------------------------
    def _download_token(self, file_id: str, expires: int) -> str:
        message = f"{file_id}:{expires}".encode()
        return hmac.new(
            self.config.app_secret.encode("utf-8"), message, hashlib.sha1
        ).hexdigest()

    def _open_downurl(
        self, handler: _FakeHandler, form: dict[str, str]
    ) -> None:
        pick_codes = _split_csv(form.get("pick_code", ""))
        if not pick_codes:
            handler._send_json(self._fail(40100000, "参数缺失"))
            return
        by_pick = {
            node.pick_code: node
            for node in self._nodes.values()
            if node.is_file and not node.deleted
        }
        data: dict[str, Any] = {}
        for pick_code in pick_codes:
            node = by_pick.get(pick_code)
            if node is None:
                continue
            expires = int(time.time()) + self.config.download_url_ttl
            token = self._download_token(node.file_id, expires)
            url = (
                f"{self.base_url}/dl/{node.file_id}"
                f"?token={token}&expires={expires}"
            )
            data[node.file_id] = {
                "file_name": node.name,
                "file_size": node.size,
                "pick_code": node.pick_code,
                "sha1": node.sha1,
                "url": {"url": url},
            }
        if not data:
            handler._send_json(self._fail(20004, "文件不存在"))
            return
        handler._send_json(self._ok(data))

    def _handle_download(
        self, handler: _FakeHandler, path: str, query: dict[str, list[str]]
    ) -> None:
        file_id = path[len("/dl/") :].strip("/")
        token = _first(query, "token")
        expires_raw = _first(query, "expires")
        try:
            expires = int(expires_raw)
        except (TypeError, ValueError):
            handler._send_json({"state": False, "code": 403, "message": "bad token"}, 403)
            return
        if expires < int(time.time()) or not hmac.compare_digest(
            token, self._download_token(file_id, expires)
        ):
            handler._send_json(
                {"state": False, "code": 403, "message": "forbidden"}, 403
            )
            return
        node = self._active_node(file_id)
        if node is None or not node.is_file:
            handler._send_json(
                {"state": False, "code": 404, "message": "not found"}, 404
            )
            return
        data = self._blobs.get(node.sha1)
        if data is None:
            handler._send_json(
                {"state": False, "code": 404, "message": "not found"}, 404
            )
            return
        range_header = oss.header_get(handler.headers, "Range")
        try:
            byte_range = oss.parse_range(range_header, len(data))
        except oss.RangeNotSatisfiable:
            handler._send_bytes(
                b"",
                status=416,
                extra_headers={"Content-Range": f"bytes */{len(data)}"},
            )
            return
        if byte_range is None:
            handler._send_bytes(
                data,
                extra_headers={
                    "Accept-Ranges": "bytes",
                    "Content-Disposition": f'attachment; filename="{node.name}"',
                },
            )
            return
        start, end = byte_range
        chunk = data[start : end + 1]
        handler._send_bytes(
            chunk,
            status=206,
            extra_headers={
                "Accept-Ranges": "bytes",
                "Content-Range": f"bytes {start}-{end}/{len(data)}",
                "Content-Disposition": f'attachment; filename="{node.name}"',
            },
        )

    # -- upload scheduling ----------------------------------------------
    def _init_sign_response(
        self,
        handler: _FakeHandler,
        *,
        top_code: int,
        status: int,
        target: str,
        sign_key: str,
        sign_check: str,
    ) -> None:
        data = {
            "status": status,
            "code": 0,
            "pick_code": "",
            "target": target,
            "bucket": "",
            "endpoint": "",
            "object": "",
            "callback": {"callback": "", "callback_var": ""},
            "sign_key": sign_key,
            "sign_check": sign_check,
            "file_id": "",
        }
        handler._send_json(
            {
                "state": True,
                "code": int(top_code),
                "message": "",
                "data": data,
            }
        )

    def _make_sign_challenge(self, sha1: str, size: int) -> tuple[str, str]:
        start = 0
        end = min(size - 1, 99) if size > 0 else 0
        sign_key = "k" + secrets.token_hex(8)
        self._sign_challenges[sign_key] = (sha1.upper(), start, end)
        return sign_key, f"{start}-{end}"

    def _verify_sign(self, fileid: str, sign_key: str, sign_val: str) -> bool:
        challenge = self._sign_challenges.get(sign_key)
        if challenge is None:
            return False
        sha1, start, end = challenge
        if sha1 != fileid.upper():
            return False
        data = self._blobs.get(sha1)
        if data is None or start > end:
            return False
        if data:
            if start >= len(data) or end >= len(data):
                return False
            expected = hashlib.sha1(data[start : end + 1]).hexdigest().upper()
        else:
            if start != 0 or end != 0:
                return False
            expected = hashlib.sha1(b"").hexdigest().upper()
        return hmac.compare_digest(expected, sign_val.upper())

    def _new_upload_session(
        self,
        *,
        file_name: str,
        file_size: int,
        sha1: str,
        target: str,
        parent_id: str,
        upload_v2: bool,
    ) -> _UploadSession:
        pick_code = self._new_pick_code()
        object_key = f"{parent_id}/{uuid.uuid4().hex}"
        session = _UploadSession(
            pick_code=pick_code,
            file_name=file_name,
            file_size=file_size,
            sha1=sha1.upper(),
            target=target,
            parent_id=parent_id,
            bucket="fhnfile",
            object_key=object_key,
            upload_v2=upload_v2,
        )
        self._sessions[pick_code] = session
        self._object_index[(session.bucket, object_key)] = pick_code
        return session

    def _open_upload_init(
        self, handler: _FakeHandler, form: dict[str, str]
    ) -> None:
        file_name = form.get("file_name", "")
        target = form.get("target", "")
        fileid = (form.get("fileid") or "").strip().upper()
        try:
            file_size = int(form.get("file_size", ""))
        except (TypeError, ValueError):
            file_size = -1
        if not file_name or file_size < 0 or not target or not fileid:
            handler._send_json(self._fail(40100000, "参数缺失"))
            return
        match = _TARGET_RE.fullmatch(target)
        if not match:
            handler._send_json(self._fail(20009, "target 格式错误"))
            return
        parent_id = match.group(1)
        if not self._is_folder(parent_id):
            handler._send_json(self._fail(20009, "目标目录不存在"))
            return

        blob = self._blobs.get(fileid)
        seeded = blob is not None and len(blob) == file_size
        sign_key = (form.get("sign_key") or "").strip()
        sign_val = (form.get("sign_val") or "").strip()
        if sign_key or sign_val:
            if not sign_key or not sign_val or not self._verify_sign(
                fileid, sign_key, sign_val
            ):
                challenge_key, challenge_check = (
                    self._make_sign_challenge(fileid, len(blob))
                    if blob is not None
                    else ("", "")
                )
                self._init_sign_response(
                    handler,
                    top_code=702,
                    status=8,
                    target=target,
                    sign_key=challenge_key,
                    sign_check=challenge_check,
                )
                return
            if self._reject_next_sign:
                self._reject_next_sign = False
                challenge_key, challenge_check = self._make_sign_challenge(
                    fileid, len(blob) if blob is not None else 0
                )
                self._init_sign_response(
                    handler,
                    top_code=700,
                    status=6,
                    target=target,
                    sign_key=challenge_key,
                    sign_check=challenge_check,
                )
                return
        elif self.config.enable_sign_challenge and seeded and blob is not None:
            challenge_key, challenge_check = self._make_sign_challenge(
                fileid, len(blob)
            )
            self._init_sign_response(
                handler,
                top_code=701,
                status=7,
                target=target,
                sign_key=challenge_key,
                sign_check=challenge_check,
            )
            return

        if (
            self.config.default_instant_upload
            and blob is not None
            and len(blob) == file_size
        ):
            node = self._new_node(
                parent_id=parent_id,
                name=file_name,
                is_file=True,
                size=file_size,
                sha1=fileid,
            )
            if self._visibility_delay > 0:
                node.visible_at = time.monotonic() + self._visibility_delay
            data = {
                "status": 2,
                "code": 0,
                "pick_code": node.pick_code,
                "target": target,
                "bucket": "fhnfile",
                "endpoint": self.base_url,
                "object": "",
                "callback": {"callback": "", "callback_var": ""},
                "sign_key": "",
                "sign_check": "",
                "file_id": node.file_id,
            }
            handler._send_json(
                {"state": True, "code": 0, "message": "", "data": data}
            )
            return

        session = self._new_upload_session(
            file_name=file_name,
            file_size=file_size,
            sha1=fileid,
            target=target,
            parent_id=parent_id,
            upload_v2=(form.get("upload_v2", "") == "1"),
        )
        data = {
            "status": 1,
            "code": 0,
            "pick_code": session.pick_code,
            "target": target,
            "bucket": session.bucket,
            "endpoint": self.base_url,
            "object": session.object_key,
            "callback": {"callback": "cb-token", "callback_var": "cb-var"},
            "sign_key": "",
            "sign_check": "",
            "file_id": "",
        }
        handler._send_json({"state": True, "code": 0, "message": "", "data": data})

    def _open_upload_resume(
        self, handler: _FakeHandler, form: dict[str, str]
    ) -> None:
        pick_code = form.get("pick_code", "")
        if (
            not pick_code
            or not form.get("target")
            or not form.get("fileid")
            or form.get("file_size") is None
        ):
            handler._send_json(self._fail(40100000, "参数缺失"))
            return
        session = self._sessions.get(pick_code)
        if session is None:
            handler._send_json(self._fail(20004, "上传任务不存在"))
            return
        data = {
            "version": "2.0",
            "target": session.target,
            "pick_code": session.pick_code,
            "bucket": session.bucket,
            "endpoint": self.base_url,
            "object": session.object_key,
            "callback": {"callback": "cb-token", "callback_var": "cb-var"},
        }
        handler._send_json(self._ok(data))

    def _open_upload_get_token(self, handler: _FakeHandler) -> None:
        expiration = (
            datetime.now(UTC) + timedelta(hours=1)
        ).strftime("%Y-%m-%dT%H:%M:%SZ")
        data = {
            "endpoint": self.base_url,
            "AccessKeySecret": self.config.oss_access_key_secret,
            "SecurityToken": self.config.oss_security_token,
            "Expiration": expiration,
            "AccessKeyId": self.config.oss_access_key_id,
            "transfer_config": {
                "rate": int(self.config.upload_rate),
                "unit": "bytes_per_second",
            },
        }
        handler._send_json(self._ok(data))

    # ==================================================================
    # OSS
    # ==================================================================
    def _find_session(self, bucket: str, key: str) -> _UploadSession | None:
        pick_code = self._object_index.get((bucket, key))
        if pick_code is None:
            return None
        return self._sessions.get(pick_code)

    def _handle_oss(
        self,
        handler: _FakeHandler,
        method: str,
        raw_path: str,
        query: dict[str, list[str]],
        body: bytes,
    ) -> None:
        stripped = raw_path.lstrip("/")
        if not stripped or "/" not in stripped:
            handler._send_json(
                {"state": False, "code": 404, "message": "not found"}, 404
            )
            return
        bucket, encoded_key = stripped.split("/", 1)
        key = unquote(encoded_key)
        if not bucket or not key:
            handler._send_json(
                {"state": False, "code": 404, "message": "not found"}, 404
            )
            return
        ok, reason = oss.verify_oss_signature(
            handler.headers,
            method,
            bucket,
            key,
            query,
            access_key_id=self.config.oss_access_key_id,
            access_key_secret=self.config.oss_access_key_secret,
            security_token=self.config.oss_security_token,
            skip=self.config.skip_oss_signature_check,
        )
        if not ok:
            handler._send_xml(
                oss.error_xml("SignatureDoesNotMatch", reason), 403
            )
            return
        simple_query = {name: values[0] if values else "" for name, values in query.items()}
        upload_id = simple_query.get("uploadId", "")
        part_number = simple_query.get("partNumber", "")
        if method == "PUT" and upload_id and part_number:
            self._oss_upload_part(handler, bucket, key, upload_id, part_number, body)
        elif method == "POST" and "uploads" in query and not upload_id:
            self._oss_initiate_multipart(handler, bucket, key)
        elif method == "PUT" and not upload_id:
            self._oss_put_object(handler, bucket, key, body)
        elif method == "GET" and upload_id:
            self._oss_list_parts(handler, bucket, key, upload_id, query)
        elif method == "POST" and upload_id:
            self._oss_complete_multipart(handler, bucket, key, upload_id, body)
        elif method == "DELETE" and upload_id:
            self._oss_abort_multipart(handler, upload_id)
        elif method == "GET":
            self._oss_get_object(handler, bucket, key)
        else:
            handler._send_xml(oss.error_xml("InvalidRequest", "unsupported"), 400)

    def _oss_initiate_multipart(
        self, handler: _FakeHandler, bucket: str, key: str
    ) -> None:
        session = self._find_session(bucket, key)
        if session is None:
            handler._send_xml(
                oss.error_xml("NoSuchUpload", "upload session not found"), 404
            )
            return
        upload_id = "upload-" + secrets.token_hex(12)
        self._multipart[upload_id] = _MultipartUpload(
            upload_id=upload_id,
            bucket=bucket,
            key=key,
            pick_code=session.pick_code,
        )
        session.upload_id = upload_id
        handler._send_xml(oss.initiate_multipart_xml(bucket, key, upload_id))

    def _oss_upload_part(
        self,
        handler: _FakeHandler,
        bucket: str,
        key: str,
        upload_id: str,
        part_number: str,
        body: bytes,
    ) -> None:
        if self._fail_parts_remaining > 0:
            self._fail_parts_remaining -= 1
            status = self._fail_parts_status
            handler._send_xml(
                oss.error_xml("InternalError", "injected upload part failure"),
                status,
            )
            return
        upload = self._multipart.get(upload_id)
        if upload is None or upload.completed:
            handler._send_xml(
                oss.error_xml("NoSuchUpload", "upload not found"), 404
            )
            return
        try:
            number = int(part_number)
        except (TypeError, ValueError):
            handler._send_xml(
                oss.error_xml("InvalidArgument", "invalid partNumber"), 400
            )
            return
        if number < 1 or number > 10000:
            handler._send_xml(
                oss.error_xml("InvalidArgument", "invalid partNumber"), 400
            )
            return
        upload.parts[number] = body
        handler._send_bytes(
            b"",
            extra_headers={"ETag": oss.md5_etag(body)},
        )

    def _oss_list_parts(
        self,
        handler: _FakeHandler,
        bucket: str,
        key: str,
        upload_id: str,
        query: dict[str, list[str]],
    ) -> None:
        upload = self._multipart.get(upload_id)
        if upload is None:
            handler._send_xml(
                oss.error_xml("NoSuchUpload", "upload not found"), 404
            )
            return
        try:
            max_parts = int(_first(query, "max-parts", "1000"))
        except ValueError:
            max_parts = 1000
        try:
            marker = int(_first(query, "part-number-marker", "0"))
        except ValueError:
            marker = 0
        numbers = sorted(number for number in upload.parts if number > marker)
        selected = numbers[:max_parts]
        truncated = len(numbers) > len(selected)
        next_marker = selected[-1] if selected else marker
        handler._send_xml(
            oss.list_parts_xml(
                bucket,
                key,
                upload_id,
                {number: upload.parts[number] for number in selected},
                max_parts=max_parts,
                part_number_marker=marker,
                next_marker=next_marker,
                is_truncated=truncated,
            )
        )

    def _complete_session(
        self, session: _UploadSession, data: bytes
    ) -> _Node | None:
        actual_sha1 = hashlib.sha1(data).hexdigest().upper()
        if session.sha1 and actual_sha1 != session.sha1:
            return None
        self._blobs[actual_sha1] = data
        if session.status == "completed" and session.file_id:
            existing = self._nodes.get(session.file_id)
            if existing is not None and not existing.deleted:
                return existing
        node = self._new_node(
            parent_id=session.parent_id,
            name=session.file_name,
            is_file=True,
            size=len(data),
            sha1=actual_sha1,
            pick_code=session.pick_code,
        )
        if self._visibility_delay > 0:
            node.visible_at = time.monotonic() + self._visibility_delay
        session.status = "completed"
        session.content = data
        session.file_id = node.file_id
        return node

    def _oss_complete_multipart(
        self,
        handler: _FakeHandler,
        bucket: str,
        key: str,
        upload_id: str,
        body: bytes,
    ) -> None:
        upload = self._multipart.get(upload_id)
        if upload is None:
            handler._send_xml(
                oss.error_xml("NoSuchUpload", "upload not found"), 404
            )
            return
        if upload.completed:
            handler._send_xml(upload.result_xml)
            return
        try:
            requested = oss.parse_complete_multipart(body)
        except ValueError as exc:
            handler._send_xml(oss.error_xml("MalformedXML", str(exc)), 400)
            return
        chunks: list[bytes] = []
        for number, etag in requested:
            data = upload.parts.get(number)
            if data is None:
                handler._send_xml(
                    oss.error_xml(
                        "InvalidPart", f"part {number} has not been uploaded"
                    ),
                    400,
                )
                return
            if etag and etag.lower() != hashlib.md5(data).hexdigest().lower():
                handler._send_xml(
                    oss.error_xml(
                        "InvalidPart", f"etag mismatch for part {number}"
                    ),
                    400,
                )
                return
            chunks.append(data)
        final = b"".join(chunks)
        if len(final) != sum(len(chunk) for chunk in chunks):  # pragma: no cover
            handler._send_xml(oss.error_xml("InternalError", "size mismatch"), 500)
            return
        session = self._sessions.get(upload.pick_code)
        if session is not None and session.file_size and len(final) != session.file_size:
            handler._send_xml(
                oss.error_xml(
                    "InvalidDigest",
                    f"size mismatch: expected {session.file_size}, got {len(final)}",
                ),
                400,
            )
            return
        if session is not None and session.sha1:
            actual = hashlib.sha1(final).hexdigest().upper()
            if actual != session.sha1:
                handler._send_xml(
                    oss.error_xml(
                        "InvalidDigest",
                        f"sha1 mismatch: expected {session.sha1}, got {actual}",
                    ),
                    400,
                )
                return
        if session is not None:
            node = self._complete_session(session, final)
            if node is None:  # pragma: no cover - guarded above
                handler._send_xml(oss.error_xml("InvalidDigest", "sha1 mismatch"), 400)
                return
        etag = oss.md5_etag(final)
        result_xml = oss.complete_multipart_xml(
            f"{self.base_url}/{bucket}/{key}", bucket, key, etag
        )
        upload.completed = True
        upload.result_xml = result_xml
        if self._drop_complete:
            self._drop_complete = False
            handler._drop = True
            return
        handler._send_xml(result_xml)

    def _oss_abort_multipart(self, handler: _FakeHandler, upload_id: str) -> None:
        self._multipart.pop(upload_id, None)
        handler._send_no_content()

    def _oss_put_object(
        self, handler: _FakeHandler, bucket: str, key: str, body: bytes
    ) -> None:
        session = self._find_session(bucket, key)
        if session is None:
            handler._send_xml(
                oss.error_xml("NoSuchUpload", "upload session not found"), 404
            )
            return
        content_length = handler.headers.get("Content-Length")
        if content_length is None:
            handler._send_json(
                {"state": False, "code": 411, "message": "Content-Length required"},
                411,
            )
            return
        try:
            expected_length = int(content_length)
        except ValueError:
            expected_length = -1
        if expected_length != len(body):
            handler._send_xml(oss.error_xml("InvalidArgument", "length mismatch"), 400)
            return
        if session.status == "completed":
            stored = session.content or b""
            handler._send_bytes(b"", extra_headers={"ETag": oss.md5_etag(stored)})
            return
        if session.sha1:
            actual = hashlib.sha1(body).hexdigest().upper()
            if actual != session.sha1:
                handler._send_xml(
                    oss.error_xml(
                        "InvalidDigest",
                        f"sha1 mismatch: expected {session.sha1}, got {actual}",
                    ),
                    400,
                )
                return
        session.content = body
        self._blobs.setdefault(hashlib.sha1(body).hexdigest().upper(), body)
        callback = oss.header_get(handler.headers, "x-oss-callback").strip()
        if callback:
            node = self._complete_session(session, body)
            if node is None:  # pragma: no cover - guarded above
                handler._send_xml(
                    oss.error_xml("InvalidDigest", "sha1 mismatch"), 400
                )
                return
        handler._send_bytes(b"", extra_headers={"ETag": oss.md5_etag(body)})

    def _oss_get_object(
        self, handler: _FakeHandler, bucket: str, key: str
    ) -> None:
        session = self._find_session(bucket, key)
        data: bytes | None = None
        if session is not None:
            if session.content is not None:
                data = session.content
            elif session.sha1:
                data = self._blobs.get(session.sha1)
        if data is None:
            handler._send_xml(oss.error_xml("NoSuchKey", "object not found"), 404)
            return
        range_header = oss.header_get(handler.headers, "Range")
        try:
            byte_range = oss.parse_range(range_header, len(data))
        except oss.RangeNotSatisfiable:
            handler._send_bytes(
                b"",
                status=416,
                extra_headers={"Content-Range": f"bytes */{len(data)}"},
            )
            return
        if byte_range is None:
            handler._send_bytes(data)
            return
        start, end = byte_range
        handler._send_bytes(
            data[start : end + 1],
            status=206,
            extra_headers={"Content-Range": f"bytes {start}-{end}/{len(data)}"},
        )

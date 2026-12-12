"""Minimal Aliyun OSS client for 115 upload scheduling.

115 returns a full HTTPS ``endpoint`` bound to the bucket.  Requests therefore
use path-style URLs ``<endpoint>/<bucket>/<object>`` and never prepend the
bucket to the Host header (requirement 6.1).

Signing uses OSS V1 header authentication (also used by ``oss2`` for this
endpoint style): the string to sign binds method, content-md5, content-type,
date, canonicalized ``x-oss-*`` headers and the canonicalized resource.
Temporary STS credentials are supplied via ``x-oss-security-token`` and are
kept only in memory.

The client streams request bodies from a re-openable factory so multipart
parts can be retried without buffering the object in memory.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import time
import xml.etree.ElementTree as ET
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from email.utils import formatdate
from typing import Any
from urllib.parse import quote, urlsplit

import httpx

from app.cloud115.errors import OssError, OssPermanentError, OssTransientError
from app.cloud115.scheduler import FifoRequestScheduler, RetryPolicy, parse_retry_after
from app.config import Cloud115Settings
from app.errors import (
    RemoteWriteUncertainError,
    ValidationError,
)

logger = logging.getLogger(__name__)

SIGNED_SUBRESOURCES = frozenset(
    {"uploads", "uploadId", "partNumber", "sequential", "x-oss-enable-sha1"}
)
THROTTLE_CODES = frozenset({"SlowDown", "TooManyRequests", "Throttling"})


@dataclass(frozen=True, slots=True)
class OssCredentials:
    endpoint: str
    bucket: str
    access_key_id: str
    access_key_secret: str
    security_token: str
    expiration: float = 0.0

    def __repr__(self) -> str:
        return (
            f"OssCredentials(endpoint={self.endpoint!r}, bucket={self.bucket!r}, "
            "access_key_id='***', access_key_secret='***', security_token='***')"
        )


@dataclass(frozen=True, slots=True)
class PartInfo:
    part_number: int
    etag: str
    size: int = 0


class OssClient:
    def __init__(
        self,
        settings: Cloud115Settings,
        credentials: OssCredentials,
        *,
        http: httpx.Client | None = None,
        sleep: Callable[[float], None] = time.sleep,
        scheduler: FifoRequestScheduler | None = None,
    ) -> None:
        if not credentials.endpoint:
            raise ValidationError("OSS endpoint is required")
        if not credentials.bucket:
            raise ValidationError("OSS bucket is required")
        parsed = urlsplit(credentials.endpoint)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValidationError("OSS endpoint must be an absolute http(s) URL")
        self.settings = settings
        self.credentials = credentials
        self._owns_http = http is None
        self._http = http or httpx.Client(
            timeout=httpx.Timeout(
                connect=settings.connect_timeout_seconds,
                read=max(120.0, settings.request_timeout_seconds),
                write=max(120.0, settings.request_timeout_seconds),
                pool=30.0,
            ),
            follow_redirects=False,
            headers={"User-Agent": settings.user_agent},
        )
        self._sleep = sleep
        self._scheduler = scheduler or FifoRequestScheduler(RetryPolicy.for_cloud_settings(settings))
        self._endpoint_base = credentials.endpoint.rstrip("/")
        host = (parsed.hostname or "").lower()
        # Aliyun's standard regional endpoints require virtual-hosted style
        # (third-level domain).  115's bucket-bound custom HTTPS endpoint is
        # used path-style, exactly as returned, without prepending the bucket
        # to the Host header.
        self._virtual_host = host.endswith(".aliyuncs.com")

    def close(self) -> None:
        if self._owns_http:
            self._http.close()

    def __enter__(self) -> OssClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # --------------------------------------------------------------- signing
    def _object_url(self, object_key: str, query: Sequence[tuple[str, str]] = ()) -> str:
        encoded = quote(object_key.lstrip("/"), safe="/-_.~")
        if self._virtual_host:
            parsed = urlsplit(self._endpoint_base)
            netloc = parsed.netloc
            if parsed.port:
                host = parsed.hostname or ""
                netloc = f"{self.credentials.bucket}.{host}:{parsed.port}"
            else:
                netloc = f"{self.credentials.bucket}.{parsed.netloc}"
            prefix = parsed.path.rstrip("/")
            url = f"{parsed.scheme}://{netloc}{prefix}/{encoded}"
        else:
            url = f"{self._endpoint_base}/{quote(self.credentials.bucket, safe='')}/{encoded}"
        if query:
            query_string = "&".join(
                f"{quote(str(k), safe='')}={quote(str(v), safe='')}" for k, v in query
            )
            url = f"{url}?{query_string}"
        return url

    def _sign(
        self,
        method: str,
        object_key: str,
        headers: Mapping[str, str],
        query: Sequence[tuple[str, str]],
    ) -> dict[str, str]:
        signed = {str(k): str(v) for k, v in headers.items()}
        signed.setdefault("Date", formatdate(usegmt=True))
        signed.setdefault("Content-Type", "application/octet-stream")
        if self.credentials.security_token:
            signed.setdefault("x-oss-security-token", self.credentials.security_token)
        content_md5 = signed.get("Content-MD5", "")
        content_type = signed.get("Content-Type", "")
        date = signed["Date"]
        oss_headers = {
            key.lower(): value.strip()
            for key, value in signed.items()
            if key.lower().startswith("x-oss-")
        }
        canonical_oss_headers = "".join(
            f"{key}:{oss_headers[key]}\n" for key in sorted(oss_headers)
        )
        canonical_resource = (
            f"/{self.credentials.bucket}/{object_key.lstrip('/')}"
        )
        subresources = sorted(
            (str(key), str(value))
            for key, value in query
            if str(key) in SIGNED_SUBRESOURCES
        )
        if subresources:
            canonical_resource += "?" + "&".join(
                key if value == "" else f"{key}={value}" for key, value in subresources
            )
        string_to_sign = (
            f"{method}\n{content_md5}\n{content_type}\n{date}\n"
            f"{canonical_oss_headers}{canonical_resource}"
        )
        digest = hmac.new(
            self.credentials.access_key_secret.encode("utf-8"),
            string_to_sign.encode("utf-8"),
            hashlib.sha1,
        ).digest()
        signed["Authorization"] = (
            f"OSS {self.credentials.access_key_id}:{base64.b64encode(digest).decode('ascii')}"
        )
        return signed

    # -------------------------------------------------------------- requests
    def _request(
        self,
        method: str,
        object_key: str,
        *,
        operation: str,
        query: Sequence[tuple[str, str]] = (),
        headers: Mapping[str, str] | None = None,
        body: bytes | Callable[[], Iterable[bytes]] | None = None,
        content_length: int | None = None,
        idempotent: bool = False,
        expect: tuple[int, ...] = (200, 201, 204),
    ) -> httpx.Response:
        url = self._object_url(object_key, query)
        base_headers = dict(headers or {})
        if content_length is not None:
            base_headers["Content-Length"] = str(content_length)
        attempt = 0
        rate_attempt = 0
        while True:
            try:
                with self._scheduler.slot():
                    # Generate Date and open the body only after admission.
                    request_headers = self._sign(method, object_key, base_headers, query)
                    payload: Any = body() if callable(body) else body
                    response = self._http.request(
                        method, url, headers=request_headers, content=payload
                    )
                    if response.status_code in expect:
                        return response
                    # A generic 5xx is not necessarily a rejected write.
                    error = self._error_from_response(response)
                    code = error.upstream_code
                    retry_after = parse_retry_after(response.headers.get("Retry-After"))
                    if response.status_code == 429 or code in THROTTLE_CODES:
                        self._scheduler.on_rate_limit(
                            rate_attempt, endpoint=f"OSS:{operation}",
                            upstream_code=code if code in THROTTLE_CODES else response.status_code,
                            upstream_status=response.status_code, retry_after=retry_after,
                        )
                        rate_attempt += 1
                        continue
                    if response.status_code == 503 and retry_after is not None:
                        # Honor service unavailability without assuming a write was rejected.
                        self._scheduler.penalize(
                            attempt, retry_after=retry_after, endpoint=f"OSS:{operation}",
                            upstream_code=503, upstream_status=503,
                        )
            except (httpx.ConnectError, httpx.ConnectTimeout) as exc:
                if attempt < self.settings.max_retries:
                    self._sleep(self._backoff(attempt))
                    attempt += 1
                    continue
                raise OssTransientError(
                    f"cannot connect to OSS: {type(exc).__name__}"
                ) from exc
            except httpx.HTTPError as exc:
                if idempotent and attempt < self.settings.max_retries:
                    self._sleep(self._backoff(attempt))
                    attempt += 1
                    continue
                raise RemoteWriteUncertainError(
                    f"OSS request outcome unknown ({type(exc).__name__})"
                ) from exc

            if response.status_code >= 500:
                if idempotent and attempt < self.settings.max_retries:
                    self._sleep(self._backoff(attempt))
                    attempt += 1
                    continue
                raise OssTransientError(
                    f"OSS HTTP {response.status_code}",
                    http_status=response.status_code,
                    retryable=True,
                )
            raise error

    def _backoff(self, attempt: int) -> float:
        return min(
            self.settings.backoff_max_seconds,
            self.settings.backoff_base_seconds * (2**attempt),
        )

    @staticmethod
    def _error_from_response(response: httpx.Response) -> OssError:
        code = ""
        message = response.text[:500]
        request_id = response.headers.get("x-oss-request-id", "")
        try:
            root = ET.fromstring(response.content)
            for element in root.iter():
                tag = element.tag.rsplit("}", 1)[-1]
                if tag == "Code":
                    code = element.text or ""
                elif tag == "Message":
                    message = element.text or message
        except ET.ParseError:
            pass
        error_cls = OssPermanentError if response.status_code < 500 else OssTransientError
        return error_cls(
            f"OSS {response.status_code} {code}: {message}".strip(),
            upstream_code=code or response.status_code,
            http_status=response.status_code,
            details={"request_id": request_id},
        )

    def _callback_headers(self, callback: Mapping[str, str] | None) -> dict[str, str]:
        if not callback:
            return {}
        return {
            key: self._encode_callback(value)
            for key, value in callback.items()
            if key in {"x-oss-callback", "x-oss-callback-var"} and value
        }

    @staticmethod
    def _encode_callback(value: str) -> str:
        """OSS requires callback/callback-var to be a base64-encoded JSON body."""
        text = str(value).strip()
        compact = "".join(text.split())
        # 115 normally returns an already base64-encoded JSON callback.  Accept
        # that form (also unpadded or with whitespace) so it is not
        # double-encoded into a URL that OSS cannot parse.
        candidates = [compact]
        if "-" in compact or "_" in compact:
            candidates.append(compact.translate(str.maketrans("-_", "+/")))
        for candidate in candidates:
            if not candidate or len(candidate) % 4 == 1:
                continue
            padded = candidate + "=" * (-len(candidate) % 4)
            try:
                decoded = base64.b64decode(padded, validate=True)
                parsed = json.loads(decoded.decode("utf-8"))
            except (ValueError, UnicodeDecodeError):
                continue
            if isinstance(parsed, (dict, list)):
                return base64.b64encode(decoded).decode("ascii")
        return base64.b64encode(text.encode("utf-8")).decode("ascii")

    # ------------------------------------------------------------ operations
    def put_object(
        self,
        object_key: str,
        body_factory: Callable[[], Iterable[bytes]],
        *,
        length: int,
        content_type: str = "application/octet-stream",
        callback: Mapping[str, str] | None = None,
        traffic_limit_bps: int | None = None,
    ) -> str:
        headers = {
            "Content-Type": content_type,
            **self._callback_headers(callback),
        }
        if traffic_limit_bps and traffic_limit_bps > 0:
            headers["x-oss-traffic-limit"] = str(int(traffic_limit_bps))
        response = self._request(
            "PUT",
            object_key,
            operation="PutObject",
            headers=headers,
            body=body_factory,
            content_length=length,
            idempotent=False,
        )
        return _etag(response.headers.get("ETag", ""))

    def initiate_multipart(
        self,
        object_key: str,
        *,
        content_type: str = "application/octet-stream",
        callback: Mapping[str, str] | None = None,
    ) -> str:
        response = self._request(
            "POST",
            object_key,
            operation="InitiateMultipartUpload",
            query=(
                ("uploads", ""),
                ("sequential", ""),
                ("x-oss-enable-sha1", ""),
            ),
            headers={
                "Content-Type": content_type,
                **self._callback_headers(callback),
            },
            idempotent=False,
        )
        root = _xml(response.content)
        upload_id = _child_text(root, "UploadId")
        if not upload_id:
            raise OssError(
                "OSS initiate multipart returned no UploadId: "
                f"bucket={self.credentials.bucket!r}, object={object_key!r}"
            )
        return upload_id

    def upload_part(
        self,
        object_key: str,
        upload_id: str,
        part_number: int,
        body_factory: Callable[[], Iterable[bytes]],
        *,
        length: int,
    ) -> str:
        response = self._request(
            "PUT",
            object_key,
            operation="UploadPart",
            query=(("partNumber", str(part_number)), ("uploadId", upload_id)),
            headers={"Content-Type": "application/octet-stream"},
            body=body_factory,
            content_length=length,
            idempotent=True,
        )
        etag = _etag(response.headers.get("ETag", ""))
        if not etag:
            raise OssError(
                "OSS UploadPart returned no ETag: "
                f"object={object_key!r}, upload_id={upload_id!r}, "
                f"part_number={part_number}"
            )
        return etag

    def list_parts(self, object_key: str, upload_id: str) -> dict[int, PartInfo]:
        parts: dict[int, PartInfo] = {}
        marker = "0"
        for _ in range(1000):
            response = self._request(
                "GET",
                object_key,
                operation="ListParts",
                query=(
                    ("uploadId", upload_id),
                    ("part-number-marker", marker),
                    ("max-parts", "1000"),
                ),
                idempotent=True,
            )
            root = _xml(response.content)
            for part in root.iter():
                if part.tag.rsplit("}", 1)[-1] != "Part":
                    continue
                number = _child_int(part, "PartNumber")
                etag = _child_text(part, "ETag")
                size = _child_int(part, "Size")
                if number is not None:
                    parts[number] = PartInfo(number, _etag(etag), size)
            truncated = _child_text(root, "IsTruncated").lower() == "true"
            next_marker = _child_text(root, "NextPartNumberMarker")
            if not truncated or not next_marker or next_marker == marker:
                return parts
            marker = next_marker
        raise OssError(
            "OSS ListParts pagination did not terminate: "
            f"object={object_key!r}, upload_id={upload_id!r}, "
            f"last_marker={marker!r}"
        )

    def complete_multipart(
        self,
        object_key: str,
        upload_id: str,
        parts: Sequence[PartInfo],
        *,
        callback: Mapping[str, str] | None = None,
        traffic_limit_bps: int | None = None,
    ) -> str:
        if not parts:
            raise ValidationError(
                "complete_multipart requires at least one part: "
                f"object={object_key!r}, upload_id={upload_id!r}"
            )
        root = ET.Element("CompleteMultipartUpload")
        for part in sorted(parts, key=lambda item: item.part_number):
            node = ET.SubElement(root, "Part")
            ET.SubElement(node, "PartNumber").text = str(part.part_number)
            ET.SubElement(node, "ETag").text = f'"{part.etag}"'
        body = ET.tostring(root, encoding="utf-8", xml_declaration=True)
        headers = {
            "Content-Type": "application/xml",
            **self._callback_headers(callback),
        }
        if traffic_limit_bps and traffic_limit_bps > 0:
            headers["x-oss-traffic-limit"] = str(int(traffic_limit_bps))
        response = self._request(
            "POST",
            object_key,
            operation="CompleteMultipartUpload",
            query=(("uploadId", upload_id),),
            headers=headers,
            body=body,
            content_length=len(body),
            idempotent=False,
        )
        etag = _etag(response.headers.get("ETag", ""))
        if not etag:
            try:
                etag = _etag(_child_text(_xml(response.content), "ETag"))
            except ET.ParseError:
                etag = ""
        return etag

    def abort_multipart(
        self, object_key: str, upload_id: str
    ) -> None:
        try:
            self._request(
                "DELETE",
                object_key,
                operation="AbortMultipartUpload",
                query=(("uploadId", upload_id),),
                idempotent=True,
                expect=(200, 204),
            )
        except OssError as exc:
            if getattr(exc, "http_status", None) == 404:
                return
            raise


def _etag(value: str) -> str:
    return (value or "").strip().strip('"')


def _xml(content: bytes) -> ET.Element:
    try:
        return ET.fromstring(content)
    except ET.ParseError as exc:
        raise OssError("OSS returned malformed XML") from exc


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _child_text(root: ET.Element, name: str) -> str:
    for element in root.iter():
        if _local(element.tag) == name:
            return (element.text or "").strip()
    return ""


def _child_int(root: ET.Element, name: str) -> int | None:
    text = _child_text(root, name)
    try:
        return int(text)
    except (TypeError, ValueError):
        return None

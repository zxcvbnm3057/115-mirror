"""Aliyun OSS SigV1 helpers + XML builders for the fake 115 upload backend.

This module is intentionally dependency free (stdlib only).  It implements just
enough of the Aliyun OSS REST API for 115 style uploads:

* SigV1 header authentication (``Authorization: OSS <AccessKeyId>:<signature>``)
* canonicalized ``x-oss-*`` headers / canonicalized resource
* InitiateMultipartUpload / UploadPart / ListParts / CompleteMultipartUpload
  XML documents
* ``Range`` header parsing used by the fake download endpoint

The functions are pure; all mutable state lives in
:mod:`tests.fake115.server`.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import xml.etree.ElementTree as ET
from collections.abc import Mapping
from typing import Any

#: Query parameters that participate in the OSS "CanonicalizedResource".
OSS_SUBRESOURCES: tuple[str, ...] = (
    "partNumber",
    "uploadId",
    "uploads",
    "sequential",
    "x-oss-enable-sha1",
)

#: Header that carries the STS token.  Standard OSS includes it in the
#: canonicalized headers, so signing helpers include it by default.
SECURITY_TOKEN_HEADER = "x-oss-security-token"

_EMPTY = ""


# ---------------------------------------------------------------------------
# Header helpers
# ---------------------------------------------------------------------------
def header_get(headers: Mapping[str, Any] | Any, name: str) -> str:
    """Case-insensitive header lookup returning ``""`` for missing headers."""

    value: Any = None
    getter = getattr(headers, "get", None)
    if getter is not None:
        value = getter(name)
        if value is None:
            value = getter(name.title())
        if value is None:
            value = getter(name.lower())
    if value is None:
        return _EMPTY
    return str(value)


def _query_items(query: Mapping[str, Any] | None) -> dict[str, str]:
    """Normalise ``parse_qs`` output (or a plain mapping) to first values."""

    result: dict[str, str] = {}
    if not query:
        return result
    for key, value in query.items():
        if isinstance(value, (list, tuple)):
            result[str(key)] = str(value[0]) if value else ""
        else:
            result[str(key)] = "" if value is None else str(value)
    return result


def canonicalized_oss_headers(
    headers: Mapping[str, Any] | Any, *, include_security_token: bool = True
) -> str:
    """Return the sorted, lower-cased ``x-oss-*`` headers block."""

    items: list[tuple[str, str]] = []
    items_iter: Any = (
        headers.items() if hasattr(headers, "items") else []
    )
    for name, value in items_iter:
        lname = str(name).lower()
        if not lname.startswith("x-oss-"):
            continue
        if not include_security_token and lname == SECURITY_TOKEN_HEADER:
            continue
        items.append((lname, str(value).strip()))
    items.sort(key=lambda item: item[0])
    return "".join(f"{name}:{value}\n" for name, value in items)


def canonicalized_resource(
    bucket: str,
    key: str,
    query: Mapping[str, Any] | None = None,
) -> str:
    """``/bucket/key`` plus sorted sub-resources (``?partNumber=..&uploadId=..``)."""

    resource = f"/{bucket}/{key}"
    values = _query_items(query)
    parts: list[str] = []
    for name in sorted(OSS_SUBRESOURCES):
        if name not in values:
            continue
        value = values[name]
        if value:
            parts.append(f"{name}={value}")
        else:
            parts.append(name)
    if parts:
        resource += "?" + "&".join(parts)
    return resource


def build_string_to_sign(
    method: str,
    *,
    content_md5: str,
    content_type: str,
    date: str,
    canonical_headers: str,
    resource: str,
) -> str:
    """Compose the OSS V1 string-to-sign."""

    return (
        f"{method.upper()}\n"
        f"{content_md5}\n"
        f"{content_type}\n"
        f"{date}\n"
        f"{canonical_headers}"
        f"{resource}"
    )


def sign_v1(secret: str, string_to_sign: str) -> str:
    """Base64 encoded HMAC-SHA1 signature."""

    digest = hmac.new(
        secret.encode("utf-8"), string_to_sign.encode("utf-8"), hashlib.sha1
    ).digest()
    return base64.b64encode(digest).decode("ascii")


def parse_authorization(headers: Mapping[str, Any] | Any) -> tuple[str, str] | None:
    """Split an ``Authorization: OSS AK:signature`` header."""

    raw = header_get(headers, "Authorization").strip()
    if not raw.startswith("OSS "):
        return None
    rest = raw[4:].strip()
    if ":" not in rest:
        return None
    access_key, signature = rest.split(":", 1)
    return access_key.strip(), signature.strip()


def verify_oss_signature(
    headers: Mapping[str, Any] | Any,
    method: str,
    bucket: str,
    key: str,
    query: Mapping[str, Any] | None,
    *,
    access_key_id: str,
    access_key_secret: str,
    security_token: str | None = None,
    skip: bool = False,
) -> tuple[bool, str]:
    """Validate an OSS SigV1 Authorization header.

    Returns ``(ok, reason)``.  A few equivalent string-to-sign layouts are
    accepted so a hand written client that uses ``x-oss-date`` or omits the
    security token from the canonical headers still interoperates, mirroring
    how tolerant real OSS clients can be.
    """

    if skip:
        return True, "signature check disabled"
    parsed = parse_authorization(headers)
    if parsed is None:
        return False, "missing Authorization: OSS header"
    provided_key, provided_signature = parsed
    if provided_key != access_key_id:
        return False, "unknown AccessKeyId"

    token_header = header_get(headers, SECURITY_TOKEN_HEADER).strip()
    if security_token and token_header and token_header != security_token:
        return False, "invalid SecurityToken"

    content_md5 = header_get(headers, "Content-MD5")
    content_type = header_get(headers, "Content-Type")
    date_candidates: list[str] = []
    for candidate in (
        header_get(headers, "Date"),
        header_get(headers, "x-oss-date"),
        "",
    ):
        if candidate not in date_candidates:
            date_candidates.append(candidate)

    resource = canonicalized_resource(bucket, key, query)
    for date in date_candidates:
        for include_token in (True, False):
            canonical = canonicalized_oss_headers(
                headers, include_security_token=include_token
            )
            string_to_sign = build_string_to_sign(
                method,
                content_md5=content_md5,
                content_type=content_type,
                date=date,
                canonical_headers=canonical,
                resource=resource,
            )
            expected = sign_v1(access_key_secret, string_to_sign)
            if hmac.compare_digest(expected, provided_signature):
                return True, "ok"
    return False, "signature mismatch"


# ---------------------------------------------------------------------------
# ETag / hashing
# ---------------------------------------------------------------------------
def md5_etag(data: bytes) -> str:
    """Return an OSS ETag (quoted MD5 hex digest)."""

    return '"' + hashlib.md5(data).hexdigest() + '"'


def sha1_upper(data: bytes) -> str:
    return hashlib.sha1(data).hexdigest().upper()


# ---------------------------------------------------------------------------
# XML builders
# ---------------------------------------------------------------------------
def _tostring(root: ET.Element) -> str:
    return ET.tostring(root, encoding="unicode")


def error_xml(code: str, message: str, *, request_id: str = "fake115-oss") -> str:
    root = ET.Element("Error")
    ET.SubElement(root, "Code").text = code
    ET.SubElement(root, "Message").text = message
    ET.SubElement(root, "RequestId").text = request_id
    ET.SubElement(root, "HostId").text = "fake115"
    return _tostring(root)


def initiate_multipart_xml(bucket: str, key: str, upload_id: str) -> str:
    root = ET.Element("InitiateMultipartUploadResult")
    ET.SubElement(root, "Bucket").text = bucket
    ET.SubElement(root, "Key").text = key
    ET.SubElement(root, "UploadId").text = upload_id
    return _tostring(root)


def list_parts_xml(
    bucket: str,
    key: str,
    upload_id: str,
    parts: Mapping[int, bytes],
    *,
    max_parts: int = 1000,
    part_number_marker: int = 0,
    next_marker: int | None = None,
    is_truncated: bool = False,
) -> str:
    root = ET.Element("ListPartsResult")
    ET.SubElement(root, "Bucket").text = bucket
    ET.SubElement(root, "Key").text = key
    ET.SubElement(root, "UploadId").text = upload_id
    ET.SubElement(root, "PartNumberMarker").text = str(part_number_marker)
    if next_marker is None:
        next_marker = max(parts, default=0)
    ET.SubElement(root, "NextPartNumberMarker").text = str(next_marker)
    ET.SubElement(root, "MaxParts").text = str(max_parts)
    ET.SubElement(root, "IsTruncated").text = "true" if is_truncated else "false"
    for number in sorted(parts):
        part = ET.SubElement(root, "Part")
        ET.SubElement(part, "PartNumber").text = str(number)
        ET.SubElement(part, "LastModified").text = "1970-01-01T00:00:00.000Z"
        ET.SubElement(part, "ETag").text = md5_etag(parts[number])
        ET.SubElement(part, "Size").text = str(len(parts[number]))
    return _tostring(root)


def complete_multipart_xml(
    location: str, bucket: str, key: str, etag: str
) -> str:
    root = ET.Element("CompleteMultipartUploadResult")
    ET.SubElement(root, "Location").text = location
    ET.SubElement(root, "Bucket").text = bucket
    ET.SubElement(root, "Key").text = key
    ET.SubElement(root, "ETag").text = etag
    return _tostring(root)


def _local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def parse_complete_multipart(body: bytes) -> list[tuple[int, str | None]]:
    """Parse a ``CompleteMultipartUpload`` document.

    Returns the list of ``(part_number, etag_or_none)`` in document order.
    Raises :class:`ValueError` for malformed documents.
    """

    if not body.strip():
        raise ValueError("empty CompleteMultipartUpload body")
    try:
        root = ET.fromstring(body)
    except ET.ParseError as exc:  # pragma: no cover - defensive
        raise ValueError(f"invalid XML: {exc}") from exc
    if _local_name(root.tag) != "CompleteMultipartUpload":
        raise ValueError("unexpected root element")
    result: list[tuple[int, str | None]] = []
    for part in root:
        if _local_name(part.tag) != "Part":
            continue
        number: int | None = None
        etag: str | None = None
        for child in part:
            name = _local_name(child.tag)
            text = (child.text or "").strip()
            if name == "PartNumber":
                try:
                    number = int(text)
                except ValueError as exc:
                    raise ValueError(f"invalid part number: {text!r}") from exc
            elif name == "ETag":
                etag = text.strip('"')
        if number is None:
            raise ValueError("Part without PartNumber")
        result.append((number, etag))
    if not result:
        raise ValueError("CompleteMultipartUpload has no parts")
    return result


# ---------------------------------------------------------------------------
# HTTP Range
# ---------------------------------------------------------------------------
class RangeNotSatisfiable(ValueError):
    """Raised when a ``Range`` header cannot be satisfied for a resource."""


def parse_range(header: str, size: int) -> tuple[int, int] | None:
    """Parse a single-range ``Range`` header.

    Returns ``(start, end)`` inclusive or ``None`` when the header is absent /
    not a bytes range (and should be ignored).  Raises
    :class:`RangeNotSatisfiable` for unsatisfiable byte ranges.
    """

    if not header:
        return None
    text = header.strip()
    if not text.lower().startswith("bytes="):
        return None
    spec = text[6:].split(",", 1)[0].strip()
    if "-" not in spec:
        raise RangeNotSatisfiable(header)
    start_text, end_text = spec.split("-", 1)
    start_text = start_text.strip()
    end_text = end_text.strip()
    if not start_text:
        # Suffix range: last N bytes.
        if not end_text.isdigit():
            raise RangeNotSatisfiable(header)
        suffix = int(end_text)
        if suffix <= 0 or size == 0:
            raise RangeNotSatisfiable(header)
        start = max(0, size - suffix)
        end = size - 1
        return start, end
    if not start_text.isdigit():
        raise RangeNotSatisfiable(header)
    start = int(start_text)
    if start >= size:
        raise RangeNotSatisfiable(header)
    if end_text:
        if not end_text.isdigit():
            raise RangeNotSatisfiable(header)
        end = min(int(end_text), size - 1)
        if end < start:
            raise RangeNotSatisfiable(header)
    else:
        end = size - 1
    return start, end

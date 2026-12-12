"""Resumable downloads and ranged reads from 115.

Downloads never forward the 115 Bearer token to the object-storage URL
(requirement 6.1).  The download URL is re-fetched when it expires and the
partial file is resumed with an HTTP ``Range`` request; servers that ignore
Range cause a safe restart.  A persisted ``.part.json`` sidecar records the
identity of the download so an interrupted process can continue later.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

from app.cloud115.api import DownloadInfo, Open115Client
from app.cloud115.errors import RemoteNotFoundError
from app.config import Cloud115Settings
from app.errors import (
    ConflictError,
    IntegrityError,
    TransientUpstreamError,
    UpstreamError,
    ValidationError,
)
from app.utils.atomic import atomic_write_text, fsync_directory, read_json
from app.utils.streams import ProgressTracker

logger = logging.getLogger(__name__)

DOWNLOAD_STATE_VERSION = 1
CHUNK_SIZE = 1024 * 1024


@dataclass(frozen=True, slots=True)
class DownloadState:
    file_id: str
    size: int
    sha1: str
    offset: int
    file_name: str = ""
    version: int = DOWNLOAD_STATE_VERSION
    updated_at: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "file_id": self.file_id,
            "size": self.size,
            "sha1": self.sha1,
            "offset": self.offset,
            "file_name": self.file_name,
            "updated_at": self.updated_at,
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> DownloadState | None:
        try:
            if int(payload.get("version", 0)) != DOWNLOAD_STATE_VERSION:
                return None
            return cls(
                file_id=str(payload["file_id"]),
                size=int(payload["size"]),
                sha1=str(payload.get("sha1", "")),
                offset=max(0, int(payload.get("offset", 0))),
                file_name=str(payload.get("file_name", "")),
                updated_at=float(payload.get("updated_at", 0.0)),
            )
        except (KeyError, TypeError, ValueError):
            return None


@dataclass(frozen=True, slots=True)
class DownloadResult:
    path: Path
    file_id: str
    size: int
    sha1: str
    downloaded_bytes: int
    resumed_from: int = 0
    already_complete: bool = False


class DownloadManager:
    def __init__(
        self,
        client: Open115Client,
        *,
        settings: Cloud115Settings | None = None,
        http: httpx.Client | None = None,
        concurrency: int | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.client = client
        self.settings = settings or client.settings
        self._owns_http = http is None
        self._http = http or httpx.Client(
            timeout=httpx.Timeout(
                connect=self.settings.connect_timeout_seconds,
                read=max(60.0, self.settings.request_timeout_seconds),
                write=max(60.0, self.settings.request_timeout_seconds),
                pool=30.0,
            ),
            follow_redirects=True,
            headers={"User-Agent": self.settings.user_agent},
        )
        self._semaphore = threading.BoundedSemaphore(
            max(1, int(concurrency or self.settings.download_concurrency))
        )
        self._sleep = sleep
        self._clock = clock

    def close(self) -> None:
        if self._owns_http:
            self._http.close()

    def __enter__(self) -> DownloadManager:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # ------------------------------------------------------------- metadata
    def _resolve_metadata(
        self,
        file_id: str,
        *,
        pick_code: str | None,
        expected_size: int | None,
        expected_sha1: str | None,
    ) -> tuple[str, int, str, str]:
        """Return ``(pick_code, size, sha1, file_name)``, verifying identity."""
        code = pick_code or ""
        size = expected_size
        sha1 = (expected_sha1 or "").upper()
        name = ""
        if not code or size is None or not sha1:
            info = self.client.folder_info(file_id)
            if info.is_folder:
                raise ValidationError(
                    f"file_id points to a folder, not a file: {file_id!r}"
                )
            code = code or info.pick_code
            if size is None:
                size = info.size
            sha1 = sha1 or info.sha1.upper()
            name = info.name
        if not code:
            raise RemoteNotFoundError(
                f"115 file has no pick_code; cannot download: file_id={file_id!r}"
            )
        if size is None:
            raise UpstreamError(
                f"115 file size is unknown; cannot download: file_id={file_id!r}"
            )
        return code, int(size), sha1, name

    def _fetch_url(
        self,
        file_id: str,
        pick_code: str,
        *,
        expected_size: int,
        expected_sha1: str,
    ) -> DownloadInfo:
        info = self.client.download_url(pick_code)
        if info.file_id and info.file_id != file_id:
            raise IntegrityError(
                f"115 downurl returned a different file id: {info.file_id} != {file_id}"
            )
        if info.file_size and info.file_size != expected_size:
            raise IntegrityError(
                f"115 downurl size mismatch: {info.file_size} != {expected_size}"
            )
        if expected_sha1 and info.sha1 and info.sha1.upper() != expected_sha1:
            raise IntegrityError(
                "115 downurl SHA1 does not match the expected value: "
                f"file_id={file_id!r}, expected={expected_sha1}, "
                f"actual={info.sha1.upper()}"
            )
        if not info.url:
            raise UpstreamError(
                f"115 downurl returned an empty URL: file_id={file_id!r}"
            )
        return info

    # -------------------------------------------------------------- download
    def download_file(
        self,
        file_id: str,
        target: str | Path,
        *,
        pick_code: str | None = None,
        expected_size: int | None = None,
        expected_sha1: str | None = None,
        resume: bool = True,
        overwrite: bool = False,
        progress: Callable[[int, int], None] | None = None,
    ) -> DownloadResult:
        target_path = Path(target)
        if target_path.is_symlink():
            raise ConflictError("refusing to write through a symbolic link")
        target_path.parent.mkdir(parents=True, exist_ok=True)
        code, size, sha1, name = self._resolve_metadata(
            file_id,
            pick_code=pick_code,
            expected_size=expected_size,
            expected_sha1=expected_sha1,
        )
        part_path = target_path.with_name(target_path.name + ".part")
        state_path = target_path.with_name(target_path.name + ".part.json")
        if target_path.exists() and not overwrite:
            existing_size = target_path.stat().st_size
            existing_sha1 = _sha1_file(target_path)
            if existing_size == size and (not sha1 or existing_sha1 == sha1):
                return DownloadResult(
                    path=target_path,
                    file_id=file_id,
                    size=size,
                    sha1=sha1 or existing_sha1,
                    downloaded_bytes=0,
                    already_complete=True,
                )
            raise ConflictError(
                f"target already exists and does not match the expected object: {target_path}"
            )
        offset = 0
        if resume:
            offset = self._resume_offset(state_path, part_path, file_id, size, sha1)
        else:
            self._reset_part(part_path, state_path)
        resumed_from = offset
        tracker = ProgressTracker(size)
        if offset:
            tracker.add(offset)
        with self._semaphore:
            fd = os.open(part_path, os.O_WRONLY | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
            try:
                if offset == 0:
                    os.ftruncate(fd, 0)
                else:
                    os.lseek(fd, offset, os.SEEK_SET)
                self._write_state(state_path, DownloadState(
                    file_id=file_id,
                    size=size,
                    sha1=sha1,
                    offset=offset,
                    file_name=name,
                    updated_at=self._clock(),
                ))
                offset = self._stream_to_fd(
                    fd,
                    file_id=file_id,
                    pick_code=code,
                    size=size,
                    sha1=sha1,
                    offset=offset,
                    part_path=part_path,
                    state_path=state_path,
                    tracker=tracker,
                    progress=progress,
                )
                os.fsync(fd)
            finally:
                os.close(fd)
            actual_size = part_path.stat().st_size
            if actual_size != size:
                raise IntegrityError(
                    "downloaded size mismatch: "
                    f"file_id={file_id!r}, expected={size}, actual={actual_size}"
                )
            actual_sha1 = _sha1_file(part_path)
            if sha1 and actual_sha1 != sha1.upper():
                _unlink_quietly(part_path)
                _unlink_quietly(state_path)
                raise IntegrityError(
                    "downloaded ciphertext SHA1 does not match the expected value: "
                    f"file_id={file_id!r}, expected={sha1}, actual={actual_sha1}"
                )
            os.replace(part_path, target_path)
            fsync_directory(target_path.parent)
            _unlink_quietly(state_path)
        return DownloadResult(
            path=target_path,
            file_id=file_id,
            size=size,
            sha1=sha1 or actual_sha1,
            downloaded_bytes=max(0, actual_size - resumed_from),
            resumed_from=resumed_from,
        )

    def _stream_to_fd(
        self,
        fd: int,
        *,
        file_id: str,
        pick_code: str,
        size: int,
        sha1: str,
        offset: int,
        part_path: Path,
        state_path: Path,
        tracker: ProgressTracker,
        progress: Callable[[int, int], None] | None,
    ) -> int:
        attempts = 0
        max_attempts = max(3, self.settings.max_retries + 2)
        while offset < size:
            attempts += 1
            if attempts > max_attempts:
                raise TransientUpstreamError(
                    "download did not complete within the retry budget"
                )
            info = self._fetch_url(
                file_id, pick_code, expected_size=size, expected_sha1=sha1
            )
            headers = {"Range": f"bytes={offset}-"} if offset else {}
            try:
                with self._http.stream("GET", info.url, headers=headers) as response:
                    if response.status_code == 416 and offset == size:
                        return offset
                    if response.status_code in {401, 403, 404, 410}:
                        # URL expired or revoked: fetch a new one and resume.
                        self._sleep(0.2 * attempts)
                        continue
                    if response.status_code not in {200, 206}:
                        raise TransientUpstreamError(
                            f"download URL returned HTTP {response.status_code}"
                        )
                    if response.status_code == 200 and offset > 0:
                        # Server ignored Range. Restart safely from zero.
                        offset = 0
                        os.ftruncate(fd, 0)
                        os.lseek(fd, 0, os.SEEK_SET)
                        tracker.reset(size)
                    elif response.status_code == 206:
                        range_start = _content_range_start(
                            response.headers.get("Content-Range")
                        )
                        if range_start is not None and range_start != offset:
                            raise IntegrityError(
                                f"download Range started at {range_start}, expected {offset}"
                            )
                    last_state_write = 0.0
                    for chunk in response.iter_bytes(CHUNK_SIZE):
                        if not chunk:
                            continue
                        if offset + len(chunk) > size:
                            raise IntegrityError(
                                "download exceeded the expected object size"
                            )
                        _write_all(fd, chunk)
                        offset += len(chunk)
                        tracker.add(len(chunk))
                        if progress is not None:
                            snapshot = tracker.snapshot()
                            progress(snapshot.done, size)
                        now = self._clock()
                        if now - last_state_write >= 5.0:
                            self._write_state(state_path, DownloadState(
                                file_id=file_id,
                                size=size,
                                sha1=sha1,
                                offset=offset,
                                updated_at=now,
                            ))
                            last_state_write = now
                    if offset >= size:
                        return offset
                    # Connection ended early: retry with Range from offset.
                    self._sleep(0.2 * attempts)
            except (httpx.ConnectError, httpx.ReadError, httpx.WriteError, httpx.ReadTimeout) as exc:
                if attempts >= max_attempts:
                    raise TransientUpstreamError(
                        f"download interrupted: {type(exc).__name__}"
                    ) from exc
                self._sleep(0.2 * attempts)
        return offset

    def _resume_offset(
        self,
        state_path: Path,
        part_path: Path,
        file_id: str,
        size: int,
        sha1: str,
    ) -> int:
        payload = read_json(state_path, default=None)
        if not isinstance(payload, dict):
            if part_path.exists():
                _unlink_quietly(part_path)
            return 0
        state = DownloadState.from_dict(payload)
        if state is None or state.file_id != file_id or state.size != size:
            self._reset_part(part_path, state_path)
            return 0
        if sha1 and state.sha1 and state.sha1.upper() != sha1.upper():
            self._reset_part(part_path, state_path)
            return 0
        if not part_path.exists():
            return 0
        actual = part_path.stat().st_size
        if actual > size:
            self._reset_part(part_path, state_path)
            return 0
        return actual

    def _reset_part(self, part_path: Path, state_path: Path) -> None:
        _unlink_quietly(part_path)
        _unlink_quietly(state_path)

    @staticmethod
    def _write_state(path: Path, state: DownloadState) -> None:
        atomic_write_text(
            path,
            json.dumps(state.to_dict(), sort_keys=True) + "\n",
            mode=0o600,
            fsync=False,
        )

    # ------------------------------------------------------------ ranged read
    def iter_range(
        self,
        file_id: str,
        start: int,
        length: int,
        *,
        pick_code: str | None = None,
        expected_total_size: int | None = None,
        expected_sha1: str | None = None,
        verify_full: bool = False,
    ) -> Iterator[bytes]:
        if start < 0 or length < 0:
            raise ValidationError("range start/length must be non-negative")
        code, size, sha1, _name = self._resolve_metadata(
            file_id,
            pick_code=pick_code,
            expected_size=expected_total_size,
            expected_sha1=expected_sha1,
        )
        end = start + length
        if end > size:
            raise ValidationError(
                f"range {start}-{end} exceeds object size {size}"
            )
        if length == 0:
            return
        info = self._fetch_url(file_id, code, expected_size=size, expected_sha1=sha1)
        headers = {"Range": f"bytes={start}-{end - 1}"} if length != size or start else {}
        with self._http.stream("GET", info.url, headers=headers) as response:
            if response.status_code not in {200, 206}:
                raise TransientUpstreamError(
                    f"download URL returned HTTP {response.status_code}"
                )
            skip = start
            remaining = length
            if response.status_code == 206:
                range_start = _content_range_start(
                    response.headers.get("Content-Range")
                )
                if range_start is not None and range_start != start:
                    raise IntegrityError(
                        f"download Range started at {range_start}, expected {start}"
                    )
                skip = 0
            for chunk in response.iter_bytes(CHUNK_SIZE):
                if skip:
                    if len(chunk) <= skip:
                        skip -= len(chunk)
                        continue
                    chunk = chunk[skip:]
                    skip = 0
                if not chunk:
                    continue
                if len(chunk) > remaining:
                    chunk = chunk[:remaining]
                remaining -= len(chunk)
                yield chunk
                if remaining <= 0:
                    return
        if remaining:
            raise IntegrityError(
                f"ranged download ended early ({remaining} bytes missing)"
            )

    def download_bytes(
        self,
        file_id: str,
        *,
        pick_code: str | None = None,
        expected_size: int | None = None,
        expected_sha1: str | None = None,
        max_bytes: int = 64 * 1024 * 1024,
    ) -> bytes:
        code, size, sha1, _name = self._resolve_metadata(
            file_id,
            pick_code=pick_code,
            expected_size=expected_size,
            expected_sha1=expected_sha1,
        )
        if size > max_bytes:
            raise ValidationError(
                f"object size {size} exceeds in-memory download limit {max_bytes}"
            )
        chunks: list[bytes] = []
        total = 0
        for chunk in self.iter_range(
            file_id,
            0,
            size,
            pick_code=code,
            expected_total_size=size,
            expected_sha1=sha1,
        ):
            total += len(chunk)
            if total > max_bytes:
                raise ValidationError(
                    "object exceeds in-memory download limit: "
                    f"size>{max_bytes}, file_id={file_id!r}"
                )
            chunks.append(chunk)
        data = b"".join(chunks)
        if len(data) != size:
            raise IntegrityError(
                "downloaded object length mismatch: "
                f"file_id={file_id!r}, expected={size}, actual={len(data)}"
            )
        actual_sha1 = hashlib.sha1(data, usedforsecurity=False).hexdigest().upper()
        if sha1 and actual_sha1 != sha1:
            raise IntegrityError(
                "downloaded object SHA1 mismatch: "
                f"file_id={file_id!r}, expected={sha1}, actual={actual_sha1}"
            )
        return data


def _sha1_file(path: Path) -> str:
    digest = hashlib.sha1(usedforsecurity=False)
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(CHUNK_SIZE)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest().upper()


def _content_range_start(value: str | None) -> int | None:
    if not value:
        return None
    # bytes 123-456/789
    try:
        unit, rest = value.split(" ", 1)
        if unit.lower() != "bytes":
            return None
        span = rest.split("/", 1)[0]
        start_text, _end_text = span.split("-", 1)
        return int(start_text)
    except (ValueError, AttributeError):
        return None


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise OSError("short write")
        view = view[written:]


def _unlink_quietly(path: Path) -> None:
    try:
        path.unlink()
    except FileNotFoundError:
        return
    except OSError:
        logger.warning("could not remove partial file %s", path)

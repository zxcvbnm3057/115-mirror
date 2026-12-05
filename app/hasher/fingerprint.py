"""Streaming plaintext fingerprints (SHA1 + BLAKE3 + optional 115 PREID).

The backup engine decides whether a file version may reuse an existing
ciphertext object from the *plaintext* digests (requirement 3.3) and reports
the SHA1 / first-128KiB SHA1 required by the 115 upload API (requirement 6.2).
Both are computed in the same chunked pass so a file is read exactly once with
bounded memory.

Conventions
-----------
``sha1`` and ``prefix_sha1`` are **uppercase** hexadecimal strings, matching
the 115 Open API.  ``blake3`` is **lowercase** hexadecimal.  ``prefix_sha1``
covers the first ``prefix_limit`` bytes (fewer for short files, empty file =>
SHA1 of ``b""``); ``prefix_size`` records how many bytes were actually hashed.
"""

from __future__ import annotations

import hashlib
import os
import stat
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

import blake3

from app.errors import AppError
from app.utils.streams import ProgressSnapshot, ProgressTracker

DEFAULT_CHUNK_SIZE = 1024 * 1024
DEFAULT_PREFIX_LIMIT = 128 * 1024

EMPTY_SHA1 = "DA39A3EE5E6B4B0D3255BFEF95601890AFD80709"

ProgressCallback = Callable[[ProgressSnapshot], None]


class FingerprintError(AppError):
    """A file could not be fingerprinted (I/O error, bad range, non-regular)."""

    code = "FINGERPRINT_ERROR"
    http_status = 500


class UnstableFileError(FingerprintError):
    """The file changed while it was being hashed."""

    code = "UNSTABLE_FILE"
    http_status = 409


@dataclass(frozen=True, slots=True)
class Fingerprint:
    """Plaintext fingerprint of one regular file version.

    Attributes:
        size: Plaintext length in bytes.
        sha1: Full-file SHA1, uppercase hex.
        blake3: Full-file BLAKE3, lowercase hex.
        prefix_sha1: SHA1 of the first ``prefix_limit`` bytes, uppercase hex.
        prefix_size: Number of bytes hashed for ``prefix_sha1``.
    """

    size: int
    sha1: str
    blake3: str
    prefix_sha1: str
    prefix_size: int

    def __post_init__(self) -> None:
        if self.size < 0 or self.prefix_size < 0 or self.prefix_size > self.size:
            raise ValueError("invalid fingerprint sizes")


def fingerprints_match(a: Fingerprint, b: Fingerprint) -> bool:
    """Return True when two fingerprints identify the same content.

    SHA1 and BLAKE3 are compared case-insensitively so fingerprints loaded from
    older rows (lowercase SHA1) still match.  Attributes are deliberately not
    part of this comparison (requirement 3.3).
    """
    return (
        a.size == b.size
        and a.sha1.upper() == b.sha1.upper()
        and a.blake3.lower() == b.blake3.lower()
    )


def content_identity(fp: Fingerprint) -> tuple[int, str, str]:
    """Hashable content identity used as an index/dictionary key."""
    return (fp.size, fp.sha1.upper(), fp.blake3.lower())


def compute_prefix_sha1(data: bytes, limit: int | None = None) -> str:
    """Uppercase SHA1 of ``data`` truncated to ``limit`` bytes.

    ``limit=None`` hashes all of ``data``.  Intended for small buffers; file
    hashing goes through :class:`Fingerprinter` and stays streaming.
    """
    if limit is not None and limit < 0:
        raise ValueError("limit must be non-negative")
    payload = data if limit is None else data[:limit]
    return hashlib.sha1(payload).hexdigest().upper()


def _as_chunks(source: BinaryIO | Iterable[bytes], chunk_size: int) -> Iterator[bytes]:
    if isinstance(source, (bytes, bytearray, memoryview)):
        yield bytes(source)
        return
    read = getattr(source, "read", None)
    if callable(read):
        while True:
            block = read(chunk_size)
            if not block:
                return
            yield block
    else:
        yield from source  # type: ignore[misc]


def _consume(
    chunks: Iterable[bytes],
    *,
    total_size: int | None,
    progress: ProgressCallback | None,
    prefix_limit: int,
    enforce_total: bool = True,
) -> Fingerprint:
    sha1 = hashlib.sha1()
    blake3_hasher = blake3.blake3()
    prefix = hashlib.sha1()
    prefix_remaining = prefix_limit
    size = 0
    tracker = (
        ProgressTracker(total=total_size, callback=progress)
        if progress is not None
        else None
    )
    if tracker is not None:
        tracker.add(0)  # publish the initial snapshot (useful for UIs)
    for chunk in chunks:
        if not isinstance(chunk, (bytes, bytearray, memoryview)):
            raise FingerprintError("stream produced a non-bytes chunk")
        data = chunk if isinstance(chunk, bytes) else bytes(chunk)
        if not data:
            continue
        sha1.update(data)
        blake3_hasher.update(data)
        if prefix_remaining > 0:
            take = min(prefix_remaining, len(data))
            prefix.update(data[:take])
            prefix_remaining -= take
        size += len(data)
        if tracker is not None:
            tracker.add(len(data))
    if enforce_total and total_size is not None and size != total_size:
        raise FingerprintError(
            f"stream size mismatch: expected {total_size} bytes, got {size}",
            details={"expected": total_size, "actual": size},
        )
    return Fingerprint(
        size=size,
        sha1=sha1.hexdigest().upper(),
        blake3=blake3_hasher.hexdigest(),
        prefix_sha1=prefix.hexdigest().upper(),
        prefix_size=min(size, prefix_limit),
    )


def _identity(st: os.stat_result) -> tuple[int, int, int, int]:
    return (st.st_size, st.st_mtime_ns, st.st_ctime_ns, st.st_ino)


class Fingerprinter:
    """Streaming plaintext hasher with bounded memory.

    Args:
        chunk_size: Read block size, default 1 MiB.
        prefix_limit: Bytes covered by ``prefix_sha1``, default 128 KiB
            (the 115 PREID length).
    """

    def __init__(
        self,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        prefix_limit: int = DEFAULT_PREFIX_LIMIT,
    ) -> None:
        self.chunk_size = max(1, int(chunk_size))
        self.prefix_limit = int(prefix_limit)
        if self.prefix_limit < 0:
            raise ValueError("prefix_limit must be non-negative")

    def hash_file(
        self,
        path: str | Path,
        *,
        follow_symlinks: bool = False,
        progress: ProgressCallback | None = None,
        stable_check: bool = True,
    ) -> Fingerprint:
        """Fingerprint a regular file, one chunk at a time.

        Symlinks are refused by default (``O_NOFOLLOW``).  With
        ``stable_check`` the inode identity captured before hashing is compared
        with the descriptor afterwards (and with the path) so a file that is
        modified, truncated, appended to or replaced mid-read raises
        :class:`UnstableFileError` instead of producing a mixed fingerprint.

        ``progress`` is called with :class:`~app.utils.streams.ProgressSnapshot`
        objects (``total`` is the initial file size).
        """
        target = Path(path)
        flags = (
            os.O_RDONLY
            | getattr(os, "O_CLOEXEC", 0)
            | getattr(os, "O_NONBLOCK", 0)
        )
        if not follow_symlinks:
            flags |= getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(target, flags)
        except OSError as exc:
            raise FingerprintError(
                f"cannot open {target}: {exc}", details={"path": str(target)}
            ) from exc
        try:
            before = os.fstat(fd)
            if not stat.S_ISREG(before.st_mode):
                raise FingerprintError(
                    f"not a regular file: {target}", details={"path": str(target)}
                )
            before_identity = _identity(before)

            def chunks() -> Iterator[bytes]:
                while True:
                    try:
                        block = os.read(fd, self.chunk_size)
                    except InterruptedError:  # pragma: no cover - rare
                        continue
                    if not block:
                        return
                    yield block

            result = _consume(
                chunks(),
                total_size=before.st_size,
                progress=progress,
                prefix_limit=self.prefix_limit,
                enforce_total=False,
            )
            if stable_check:
                after = os.fstat(fd)
                if _identity(after) != before_identity:
                    raise UnstableFileError(
                        f"file changed while hashing: {target}",
                        details={
                            "path": str(target),
                            "before": before_identity,
                            "after": _identity(after),
                        },
                    )
                self._check_path_identity(target, before, follow_symlinks=follow_symlinks)
            return result
        finally:
            os.close(fd)

    def hash_stream(
        self,
        source: BinaryIO | Iterable[bytes],
        *,
        total_size: int | None = None,
        progress: ProgressCallback | None = None,
    ) -> Fingerprint:
        """Fingerprint a stream or iterable of byte chunks.

        ``total_size``, when given, is used as the progress total and must match
        the number of bytes consumed (a mismatch raises :class:`FingerprintError`),
        which makes this usable to verify decrypted output.
        """
        if total_size is not None and total_size < 0:
            raise ValueError("total_size must be non-negative")
        return _consume(
            _as_chunks(source, self.chunk_size),
            total_size=total_size,
            progress=progress,
            prefix_limit=self.prefix_limit,
        )

    def hash_region(
        self,
        path: str | Path,
        start: int,
        end_inclusive: int,
        *,
        chunk_size: int | None = None,
    ) -> str:
        """Uppercase SHA1 of the inclusive byte range ``[start, end_inclusive]``.

        Used for 115 ``sign_check`` challenges (for example ``"0-99"`` means the
        first 100 bytes).  The range must lie inside the file.  Reads use
        ``pread`` with bounded buffers so large ranges are safe.
        """
        if start < 0:
            raise FingerprintError("range start must be non-negative")
        if end_inclusive < start:
            raise FingerprintError("range end must be >= start")
        target = Path(path)
        flags = (
            os.O_RDONLY
            | getattr(os, "O_CLOEXEC", 0)
            | getattr(os, "O_NONBLOCK", 0)
            | getattr(os, "O_NOFOLLOW", 0)
        )
        try:
            fd = os.open(target, flags)
        except OSError as exc:
            raise FingerprintError(
                f"cannot open {target}: {exc}", details={"path": str(target)}
            ) from exc
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                raise FingerprintError(
                    f"not a regular file: {target}", details={"path": str(target)}
                )
            if end_inclusive >= info.st_size:
                raise FingerprintError(
                    f"range {start}-{end_inclusive} exceeds file size {info.st_size}",
                    details={"path": str(target), "size": info.st_size},
                )
            block = max(1, int(chunk_size or self.chunk_size))
            digest = hashlib.sha1()
            position = start
            remaining = end_inclusive - start + 1
            while remaining > 0:
                data = os.pread(fd, min(block, remaining), position)
                if not data:
                    raise FingerprintError(
                        f"short read in {target} at offset {position}",
                        details={"path": str(target)},
                    )
                digest.update(data)
                position += len(data)
                remaining -= len(data)
            return digest.hexdigest().upper()
        finally:
            os.close(fd)

    @staticmethod
    def _check_path_identity(
        target: Path, before: os.stat_result, *, follow_symlinks: bool
    ) -> None:
        try:
            current = os.stat(target, follow_symlinks=follow_symlinks)
        except OSError as exc:
            raise UnstableFileError(
                f"file disappeared while hashing: {target}",
                details={"path": str(target)},
            ) from exc
        if (current.st_dev, current.st_ino) != (before.st_dev, before.st_ino):
            raise UnstableFileError(
                f"file was replaced while hashing: {target}",
                details={"path": str(target)},
            )

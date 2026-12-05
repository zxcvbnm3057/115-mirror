"""Bounded-memory stream helpers.

Data paths in this project must never load a complete file into memory or spill
data buffers to disk (requirement 11.1).  These helpers exist so every module
uses the same chunked primitives.
"""

from __future__ import annotations

import os
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO, Protocol

DEFAULT_CHUNK_SIZE = 1024 * 1024


class PayloadSource(Protocol):
    """A re-openable, random-access byte source.

    Upload retries and multipart part regeneration use ``read_at``; the source
    is responsible for producing exactly the same bytes for the same offsets.
    """

    @property
    def size(self) -> int: ...

    def read_at(self, offset: int, length: int) -> bytes: ...

    def iter_range(self, start: int, end: int) -> Iterator[bytes]: ...


class FilePayloadSource:
    """Read an existing file without following symlinks by default."""

    def __init__(
        self,
        path: str | Path,
        *,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        follow_symlinks: bool = False,
    ) -> None:
        self.path = Path(path)
        self.chunk_size = max(1024, int(chunk_size))
        self.follow_symlinks = follow_symlinks
        flags = os.O_RDONLY
        if not follow_symlinks:
            flags |= getattr(os, "O_NOFOLLOW", 0)
        self._fd = os.open(self.path, flags)
        try:
            stat = os.fstat(self._fd)
            if not os.path.isfile(self.path) and not (stat.st_mode & 0o170000) == 0o100000:
                raise ValueError(f"not a regular file: {self.path}")
            self._size = stat.st_size
        except BaseException:
            os.close(self._fd)
            raise

    @property
    def size(self) -> int:
        return self._size

    def read_at(self, offset: int, length: int) -> bytes:
        if offset < 0 or length < 0:
            raise ValueError("offset/length must be non-negative")
        if offset + length > self._size:
            length = max(0, self._size - offset)
        result = bytearray()
        remaining = length
        position = offset
        while remaining > 0:
            block = os.pread(self._fd, min(remaining, self.chunk_size), position)
            if not block:
                break
            result += block
            position += len(block)
            remaining -= len(block)
        return bytes(result)

    def iter_range(self, start: int, end: int) -> Iterator[bytes]:
        if start < 0 or end < start:
            raise ValueError("invalid range")
        end = min(end, self._size)
        position = start
        while position < end:
            block = self.read_at(position, min(self.chunk_size, end - position))
            if not block:
                return
            yield block
            position += len(block)

    def close(self) -> None:
        if getattr(self, "_fd", None) is not None:
            fd, self._fd = self._fd, None
            os.close(fd)

    def __enter__(self) -> FilePayloadSource:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __del__(self) -> None:  # pragma: no cover - interpreter shutdown safety
        import contextlib

        with contextlib.suppress(Exception):
            self.close()


class BytesPayloadSource:
    """In-memory source used by tests and small objects."""

    def __init__(self, data: bytes) -> None:
        self._data = bytes(data)

    @property
    def size(self) -> int:
        return len(self._data)

    def read_at(self, offset: int, length: int) -> bytes:
        if offset < 0 or length < 0:
            raise ValueError("offset/length must be non-negative")
        return self._data[offset : offset + length]

    def iter_range(self, start: int, end: int) -> Iterator[bytes]:
        end = min(end, len(self._data))
        position = max(0, start)
        while position < end:
            yield self._data[position:end]
            position = end


ProgressCallback = Callable[[int], None]


@dataclass(frozen=True, slots=True)
class ProgressSnapshot:
    total: int | None
    done: int
    started_at: float
    updated_at: float

    @property
    def fraction(self) -> float | None:
        if not self.total:
            return None
        return min(1.0, self.done / self.total)

    def speed_bps(self, now: float | None = None) -> float:
        now = time.monotonic() if now is None else now
        elapsed = max(1e-9, now - self.started_at)
        return self.done / elapsed

    def eta_seconds(self) -> float | None:
        if not self.total:
            return None
        speed = self.speed_bps()
        if speed <= 0:
            return None
        return max(0.0, (self.total - self.done) / speed)


class ProgressTracker:
    """Thread-safe byte progress with an optional callback."""

    def __init__(
        self,
        total: int | None = None,
        callback: Callable[[ProgressSnapshot], None] | None = None,
    ) -> None:
        self._lock = threading.Lock()
        self._total = total
        self._done = 0
        self._started = time.monotonic()
        self._updated = self._started
        self._callback = callback

    def add(self, amount: int) -> None:
        with self._lock:
            self._done += max(0, int(amount))
            self._updated = time.monotonic()
            snapshot = ProgressSnapshot(
                total=self._total,
                done=self._done,
                started_at=self._started,
                updated_at=self._updated,
            )
        if self._callback is not None:
            self._callback(snapshot)

    def set_total(self, total: int) -> None:
        with self._lock:
            self._total = int(total)

    def snapshot(self) -> ProgressSnapshot:
        with self._lock:
            return ProgressSnapshot(
                total=self._total,
                done=self._done,
                started_at=self._started,
                updated_at=self._updated,
            )

    def reset(self, total: int | None = None) -> None:
        with self._lock:
            self._total = total
            self._done = 0
            self._started = self._updated = time.monotonic()


class ByteRateLimiter:
    """Thread-safe token bucket shared by all connections of one 115 account."""

    def __init__(self, bytes_per_second: int | None, *, burst_seconds: float = 1.0) -> None:
        self.rate = max(1, int(bytes_per_second)) if bytes_per_second else None
        self.capacity = float(self.rate) * max(0.1, burst_seconds) if self.rate else 0.0
        self._tokens = self.capacity
        self._last = time.monotonic()
        self._lock = threading.Lock()

    @property
    def enabled(self) -> bool:
        return self.rate is not None

    def acquire(self, amount: int) -> None:
        if not self.rate or amount <= 0:
            return
        remaining = float(amount)
        while remaining > 0:
            with self._lock:
                now = time.monotonic()
                elapsed = now - self._last
                self._last = now
                self._tokens = min(
                    self.capacity, self._tokens + elapsed * float(self.rate)
                )
                take = min(remaining, self._tokens)
                self._tokens -= take
                remaining -= take
                if take <= 0:
                    missing = min(remaining, 64 * 1024)
                    delay = missing / float(self.rate)
            if remaining > 0:
                time.sleep(max(0.001, delay))


def iter_stream(
    stream: BinaryIO, *, chunk_size: int = DEFAULT_CHUNK_SIZE
) -> Iterator[bytes]:
    while True:
        block = stream.read(chunk_size)
        if not block:
            return
        yield block


def iter_path(
    path: str | Path,
    *,
    offset: int = 0,
    length: int | None = None,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    follow_symlinks: bool = False,
) -> Iterator[bytes]:
    source = FilePayloadSource(
        path, chunk_size=chunk_size, follow_symlinks=follow_symlinks
    )
    try:
        end = source.size if length is None else min(source.size, offset + length)
        yield from source.iter_range(offset, end)
    finally:
        source.close()


def read_exact(stream: BinaryIO, size: int) -> bytes:
    blocks = bytearray()
    while len(blocks) < size:
        block = stream.read(size - len(blocks))
        if not block:
            break
        blocks += block
    return bytes(blocks)


def write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise OSError("short write")
        view = view[written:]


def drain(iterator: Iterable[bytes]) -> bytes:  # small-object convenience
    return b"".join(iterator)


def split_ranges(size: int, part_size: int, max_parts: int) -> Sequence[tuple[int, int]]:
    """Return ``(offset, length)`` tuples for multipart upload planning."""
    if size < 0 or part_size <= 0 or max_parts <= 0:
        raise ValueError("invalid range parameters")
    ranges: list[tuple[int, int]] = []
    offset = 0
    while offset < size:
        length = min(part_size, size - offset)
        ranges.append((offset, length))
        offset += length
        if len(ranges) > max_parts:
            raise ValueError(f"object requires more than {max_parts} parts")
    return ranges

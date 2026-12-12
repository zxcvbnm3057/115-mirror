"""Per-stage backup progress and byte-bounded upload buffering.

Scanning and hashing are one continuous producer stage.  Packing and uploading
consume from a buffer whose capacity is measured in bytes (not item count) and
adapts to the measured upload egress and queue wait time.
"""

from __future__ import annotations

import contextlib
import math
import os
import pickle
import threading
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


def available_cpu_count() -> int:
    """Return CPUs usable by this container, including cgroup quota/affinity."""
    counts = [os.cpu_count() or 1]
    with contextlib.suppress(AttributeError, OSError):
        counts.append(len(os.sched_getaffinity(0)))
    try:
        raw = Path("/sys/fs/cgroup/cpu.max").read_text().split()
        if raw and raw[0] != "max":
            quota, period = int(raw[0]), int(raw[1])
            if quota > 0 and period > 0:
                counts.append(math.ceil(quota / period))
    except (OSError, ValueError, IndexError):
        pass
    try:
        quota = int(Path("/sys/fs/cgroup/cpu/cpu.cfs_quota_us").read_text())
        period = int(Path("/sys/fs/cgroup/cpu/cpu.cfs_period_us").read_text())
        if quota > 0 and period > 0:
            counts.append(math.ceil(quota / period))
    except (OSError, ValueError):
        pass
    return max(1, min(counts))


STAGE_ORDER = ("SCAN_HASH", "PACK", "UPLOAD")
STAGE_LABELS = {
    "SCAN_HASH": "扫描 + Hash",
    "PACK": "打包",
    "UPLOAD": "上传",
}
STAGE_UNITS = {
    "SCAN_HASH": "bytes",
    "PACK": "bytes",
    "UPLOAD": "bytes",
}


@dataclass
class _Stage:
    key: str
    label: str
    unit: str
    done: int = 0
    total: int = 0
    message: str = ""
    state: str = "pending"
    started_at: float | None = None
    finished_at: float | None = None
    samples: deque[tuple[float, int]] = field(default_factory=deque)


class StageTracker:
    """Thread-safe independent counters for the backup pipeline stages."""

    def __init__(
        self,
        *,
        now: Callable[[], float] = time.monotonic,
        window_seconds: float = 60.0,
    ) -> None:
        self._now = now
        self._window = max(1.0, float(window_seconds))
        self._lock = threading.RLock()
        self._stages: dict[str, _Stage] = {
            key: _Stage(key=key, label=STAGE_LABELS[key], unit=STAGE_UNITS[key])
            for key in STAGE_ORDER
        }

    def start(self, key: str, message: str = "") -> None:
        with self._lock:
            stage = self._stages[key]
            if stage.state == "pending":
                stage.state = "running"
                stage.started_at = self._now()
                stage.samples.append((stage.started_at, stage.done))
            if message:
                stage.message = message

    def update(
        self,
        key: str,
        *,
        add: int = 0,
        done: int | None = None,
        total: int | None = None,
        add_total: int = 0,
        message: str | None = None,
        state: str | None = None,
    ) -> None:
        with self._lock:
            stage = self._stages[key]
            if state is not None:
                stage.state = state
            if add:
                stage.done += max(0, int(add))
            if done is not None:
                stage.done = max(0, int(done))
            if add_total:
                stage.total += max(0, int(add_total))
            if total is not None:
                stage.total = max(0, int(total))
            if stage.total and stage.done > stage.total:
                stage.total = stage.done
            if message is not None:
                stage.message = message
            stage.samples.append((self._now(), stage.done))

    def finish(self, key: str, message: str | None = None) -> None:
        with self._lock:
            stage = self._stages[key]
            stage.state = "done"
            stage.finished_at = self._now()
            stage.total = stage.done
            if message is not None:
                stage.message = message
            stage.samples.append((stage.finished_at, stage.done))

    def fail(self, message: str = "") -> None:
        with self._lock:
            for stage in self._stages.values():
                if stage.state in {"pending", "running"}:
                    stage.state = "error"
                if message:
                    stage.message = message

    def pause(self) -> None:
        with self._lock:
            for stage in self._stages.values():
                if stage.state == "running":
                    stage.state = "paused"

    def resume(self) -> None:
        with self._lock:
            for stage in self._stages.values():
                if stage.state == "paused":
                    stage.state = "running"

    def snapshot(self) -> dict[str, dict[str, Any]]:
        now = self._now()
        with self._lock:
            result: dict[str, dict[str, Any]] = {}
            for key in STAGE_ORDER:
                stage = self._stages[key]
                cutoff = now - self._window
                while stage.samples and stage.samples[0][0] < cutoff:
                    stage.samples.popleft()
                rate = 0.0
                if len(stage.samples) >= 2:
                    first_at, first_done = stage.samples[0]
                    last_at, last_done = stage.samples[-1]
                    if last_at > first_at and last_done > first_done:
                        rate = (last_done - first_done) / (last_at - first_at)
                eta = None
                if stage.total > stage.done and rate > 0:
                    eta = (stage.total - stage.done) / rate
                result[key] = {
                    "key": key,
                    "label": stage.label,
                    "unit": stage.unit,
                    "done": stage.done,
                    "total": stage.total,
                    "state": stage.state,
                    "message": stage.message,
                    "rate_bps": round(rate, 2),
                    "eta_seconds": None if eta is None else round(eta, 1),
                }
            return result




class SpoolQueue:
    """Disk-backed FIFO between the scan/hash producer and the packer.

    Metadata records are tiny compared with file data, so spooling them lets
    scanning and hashing continue at full speed even when the byte-limited
    upload buffer is full.  There is exactly one writer and one reader.
    """

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._condition = threading.Condition()
        self._write_file = self.path.open("w+b")
        self._read_file = self.path.open("rb")
        self._read_offset = 0
        self._write_offset = 0
        self._count = 0
        self._closed = False
        self._spooled_bytes = 0

    @property
    def spooled_bytes(self) -> int:
        with self._condition:
            return self._spooled_bytes

    def put(self, item: Any) -> None:
        payload = pickle.dumps(item, protocol=5)
        header = len(payload).to_bytes(8, "big")
        with self._condition:
            if self._closed:
                raise RuntimeError("spool queue is closed")
            self._write_file.seek(self._write_offset)
            self._write_file.write(header)
            self._write_file.write(payload)
            self._write_file.flush()
            self._write_offset += len(header) + len(payload)
            self._spooled_bytes += len(payload)
            self._count += 1
            self._condition.notify_all()

    def get(self) -> Any:
        with self._condition:
            while self._count == 0 and not self._closed:
                self._condition.wait()
            if self._count == 0:
                return None
            self._read_file.seek(self._read_offset)
            raw_length = self._read_file.read(8)
            if len(raw_length) != 8:
                raise RuntimeError("spool queue is truncated")
            length = int.from_bytes(raw_length, "big")
            payload = self._read_file.read(length)
            if len(payload) != length:
                raise RuntimeError("spool queue is truncated")
            self._read_offset += 8 + length
            self._spooled_bytes -= length
            self._count -= 1
            self._condition.notify_all()
            return pickle.loads(payload)

    def finish(self) -> None:
        with self._condition:
            self._closed = True
            self._condition.notify_all()

    def close(self) -> None:
        with self._condition:
            self._closed = True
            self._condition.notify_all()
        for handle in (self._read_file, self._write_file):
            with contextlib.suppress(OSError):
                handle.close()
        with contextlib.suppress(FileNotFoundError):
            os.unlink(self.path)


class AdaptiveBlockSize:
    """Choose a logical-block/pack target from upload speed and latency.

    The target aims to cover a short upload window while amortising round-trip
    latency.  Higher latency grows the target so one request spends less time
    waiting on round trips; lower speed shrinks it so a slow upload still makes
    visible progress.  The configured logical-block maximum is the hard ceiling.
    """

    def __init__(
        self,
        *,
        min_bytes: int,
        max_bytes: int,
        base_seconds: float = 2.0,
        latency_factor: float = 4.0,
        adjust_interval: float = 2.0,
        now: Callable[[], float] = time.monotonic,
    ) -> None:
        self.min_bytes = max(1, int(min_bytes))
        self.max_bytes = max(self.min_bytes, int(max_bytes))
        self.base_seconds = max(0.1, float(base_seconds))
        self.latency_factor = max(0.0, float(latency_factor))
        self._adjust_interval = max(0.2, float(adjust_interval))
        self._now = now
        self._target = self.max_bytes
        self._last_adjust = now()
        self._lock = threading.Lock()

    @property
    def target_bytes(self) -> int:
        with self._lock:
            return self._target

    def update(self, upload_bps: float, latency_seconds: float) -> int:
        with self._lock:
            if upload_bps <= 0:
                return self._target
            now = self._now()
            if now - self._last_adjust < self._adjust_interval:
                return self._target
            self._last_adjust = now
            seconds = self.base_seconds + self.latency_factor * max(
                0.0, latency_seconds
            )
            target = int(upload_bps * seconds)
            self._target = max(self.min_bytes, min(self.max_bytes, target))
            return self._target


class ByteUploadQueue:
    """A bounded upload queue whose limit is measured in bytes.

    A single item is always admitted when the buffer is empty so an oversized
    logical block cannot deadlock the pipeline.
    """

    def __init__(self, capacity_bytes: int) -> None:
        self._condition = threading.Condition()
        self._items: deque[tuple[Any, int, float]] = deque()
        self._capacity_bytes = max(1, int(capacity_bytes))
        self._buffered_bytes = 0
        self._unfinished = 0
        self._closed = False

    @property
    def capacity_bytes(self) -> int:
        with self._condition:
            return self._capacity_bytes

    @property
    def buffered_bytes(self) -> int:
        with self._condition:
            return self._buffered_bytes

    def set_capacity_bytes(self, capacity: int) -> None:
        capacity = max(1, int(capacity))
        with self._condition:
            if capacity == self._capacity_bytes:
                return
            self._capacity_bytes = capacity
            self._condition.notify_all()

    def put(self, item: Any, size: int, *, timeout: float | None = None) -> bool:
        size = max(0, int(size))
        with self._condition:
            while True:
                if self._closed:
                    raise RuntimeError("upload buffer is closed")
                if self._buffered_bytes == 0:
                    break
                if self._buffered_bytes + size <= self._capacity_bytes:
                    break
                if not self._condition.wait(timeout):
                    return False
            self._items.append((item, size, time.monotonic()))
            self._buffered_bytes += size
            self._unfinished += 1
            self._condition.notify_all()
            return True

    def get(self) -> tuple[Any, int, float]:
        with self._condition:
            while not self._items and not self._closed:
                self._condition.wait()
            if not self._items:
                return None, 0, 0.0
            item, size, enqueued_at = self._items.popleft()
            self._buffered_bytes -= size
            self._condition.notify_all()
            return item, size, enqueued_at

    def task_done(self) -> None:
        with self._condition:
            if self._unfinished > 0:
                self._unfinished -= 1
            self._condition.notify_all()

    def join(self) -> None:
        with self._condition:
            while self._unfinished > 0:
                self._condition.wait()

    def drain(self) -> int:
        with self._condition:
            count = len(self._items)
            self._items.clear()
            self._buffered_bytes = 0
            self._unfinished = max(0, self._unfinished - count)
            self._condition.notify_all()
            return count

    def close(self) -> None:
        with self._condition:
            self._closed = True
            self._condition.notify_all()


class UploadBufferController:
    """Adapt the byte capacity from recent egress speed and wait time.

    The target is a buffer covering ``target_seconds`` of the measured upload
    egress.  High average queue wait shortens the target; low wait lengthens it.
    Both the egress and wait samples use a rolling 60-second window.
    """

    def __init__(
        self,
        buffer: ByteUploadQueue,
        *,
        min_bytes: int = 8 * 1024 * 1024,
        max_bytes: int = 512 * 1024 * 1024,
        window_seconds: float = 60.0,
        adjust_interval: float = 2.0,
        now: Callable[[], float] = time.monotonic,
    ) -> None:
        self.buffer = buffer
        self.min_bytes = max(1, int(min_bytes))
        self.max_bytes = max(self.min_bytes, int(max_bytes))
        self._window = max(1.0, float(window_seconds))
        self._adjust_interval = max(0.2, float(adjust_interval))
        self._now = now
        self._lock = threading.RLock()
        self._waits: deque[tuple[float, float]] = deque()
        self._bytes: deque[tuple[float, int]] = deque()
        self._target_seconds = 15.0
        self._last_adjust = now()

    def observe_wait(self, seconds: float) -> None:
        if seconds < 0:
            return
        now = self._now()
        with self._lock:
            self._waits.append((now, float(seconds)))
            self._prune(now)

    def record_bytes(self, count: int) -> None:
        if count <= 0:
            return
        now = self._now()
        with self._lock:
            self._bytes.append((now, int(count)))
            self._prune(now)

    def _prune(self, now: float) -> None:
        cutoff = now - self._window
        for series in (self._waits, self._bytes):
            while series and series[0][0] < cutoff:
                series.popleft()

    @staticmethod
    def _total(series: deque[tuple[float, float]]) -> float:
        return sum(value for _, value in series)

    def _rate(self, series: deque[tuple[float, float]], now: float) -> float:
        if not series:
            return 0.0
        span = max(1.0, min(self._window, now - series[0][0]))
        return self._total(series) / span

    def metrics(self) -> tuple[float, float]:
        """Return ``(upload_bps, average_wait)`` from the rolling window."""
        now = self._now()
        with self._lock:
            self._prune(now)
            waits = [value for _, value in self._waits]
            avg_wait = sum(waits) / len(waits) if waits else 0.0
            return self._rate(self._bytes, now), avg_wait

    def maybe_adjust(self) -> tuple[int, float, float]:
        """Return ``(capacity_bytes, upload_bps, average_wait)``."""
        now = self._now()
        with self._lock:
            self._prune(now)
            waits = [value for _, value in self._waits]
            avg_wait = sum(waits) / len(waits) if waits else 0.0
            if now - self._last_adjust < self._adjust_interval:
                return self.buffer.capacity_bytes, self._rate(self._bytes, now), avg_wait
            self._last_adjust = now
            if avg_wait > 5.0:
                self._target_seconds = max(5.0, self._target_seconds * 0.85)
            elif avg_wait < 1.0:
                self._target_seconds = min(60.0, self._target_seconds * 1.15)
            bps = self._rate(self._bytes, now)
            desired = int(bps * self._target_seconds) if bps > 0 else self.buffer.capacity_bytes
            capacity = max(self.min_bytes, min(self.max_bytes, desired))
            self.buffer.set_capacity_bytes(capacity)
            return capacity, bps, avg_wait

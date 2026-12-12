"""Per-stage backup progress and adaptive upload buffering.

The backup runs as a four-stage pipeline: the snapshot tree is scanned, file
contents are fingerprinted, logical blocks are packed, and objects are uploaded.
This module keeps each stage's counters independent so the Web UI can show them
side by side instead of a single overwritten ``done/total`` pair.
"""

from __future__ import annotations

import queue
import threading
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

STAGE_ORDER = ("SCAN", "HASH", "PACK", "UPLOAD")
STAGE_LABELS = {
    "SCAN": "扫描",
    "HASH": "Hash",
    "PACK": "打包",
    "UPLOAD": "上传",
}
STAGE_UNITS = {
    "SCAN": "entries",
    "HASH": "bytes",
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
    """Thread-safe independent counters for the four backup stages."""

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
            if stage.total and stage.done < stage.total:
                stage.total = stage.done
            if not stage.total:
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


class AdaptiveUploadQueue(queue.Queue):
    """A regular queue whose capacity can be changed while producers wait."""

    def set_capacity(self, capacity: int) -> None:
        capacity = max(1, int(capacity))
        with self.mutex:
            if capacity == self.maxsize:
                return
            self.maxsize = capacity
            self.not_full.notify_all()


class UploadBufferController:
    """Adapt the upload queue depth from recent egress speed and wait time.

    The target is a buffer covering ``target_seconds`` of the last minute's
    upload egress.  When the measured average queue wait grows, the target is
    shortened; when the uploader keeps up, it is lengthened.  This avoids a
    permanently oversized buffer while still giving the uploader enough work.
    """

    def __init__(
        self,
        buffer: AdaptiveUploadQueue,
        *,
        min_items: int = 1,
        max_items: int = 64,
        window_seconds: float = 60.0,
        adjust_interval: float = 2.0,
        now: Callable[[], float] = time.monotonic,
    ) -> None:
        self.buffer = buffer
        self.min_items = max(1, int(min_items))
        self.max_items = max(self.min_items, int(max_items))
        self._window = max(1.0, float(window_seconds))
        self._adjust_interval = max(0.2, float(adjust_interval))
        self._now = now
        self._lock = threading.RLock()
        self._waits: deque[tuple[float, float]] = deque()
        self._bytes: deque[tuple[float, int]] = deque()
        self._blocks: deque[tuple[float, int]] = deque()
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

    def record_block(self, size: int) -> None:
        if size <= 0:
            return
        now = self._now()
        with self._lock:
            self._blocks.append((now, int(size)))
            self._prune(now)

    def _prune(self, now: float) -> None:
        cutoff = now - self._window
        for series in (self._waits, self._bytes, self._blocks):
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

    def maybe_adjust(self) -> tuple[int, float, float]:
        """Return ``(capacity, upload_bps, average_wait)`` after adjustment."""
        now = self._now()
        with self._lock:
            self._prune(now)
            if now - self._last_adjust < self._adjust_interval:
                capacity = self.buffer.maxsize
                bps = self._rate(self._bytes, now)
                waits = [value for _, value in self._waits]
                avg_wait = sum(waits) / len(waits) if waits else 0.0
                return capacity, bps, avg_wait
            self._last_adjust = now
            waits = [value for _, value in self._waits]
            avg_wait = sum(waits) / len(waits) if waits else 0.0
            if avg_wait > 5.0:
                self._target_seconds = max(5.0, self._target_seconds * 0.85)
            elif avg_wait < 1.0:
                self._target_seconds = min(60.0, self._target_seconds * 1.15)
            bps = self._rate(self._bytes, now)
            blocks = [size for _, size in self._blocks]
            avg_block = sum(blocks) / len(blocks) if blocks else 0.0
            if bps > 0 and avg_block > 0:
                desired = int((bps * self._target_seconds) / avg_block)
            else:
                desired = self.buffer.maxsize
            capacity = max(self.min_items, min(self.max_items, desired))
            self.buffer.set_capacity(capacity)
            return capacity, bps, avg_wait

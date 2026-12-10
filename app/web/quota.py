"""Cadenced, best-effort quota reads; never refresh from a page request."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

from app.errors import AuthRequiredError, ConfigError, RateLimitedError, TransientUpstreamError

if TYPE_CHECKING:
    from app.cloud115.api import UserInfo

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class QuotaState:
    state: str = "pending"
    value: UserInfo | None = None
    checked_at: float | None = None
    updated_at: float | None = None


class QuotaMonitor:
    def __init__(self, fetch: Callable[[], UserInfo], *, interval: float = 30.0):
        self._fetch = fetch
        self._interval = interval
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._thread: threading.Thread | None = None
        self._state = QuotaState()
        self._epoch = 0

    def snapshot(self) -> QuotaState:
        with self._lock:
            return self._state

    def invalidate(self) -> None:
        """Do not keep showing the old account after authorization changes."""
        with self._lock:
            self._epoch += 1
            self._state = QuotaState()
        self._wake.set()

    def refresh_once(self) -> None:
        with self._lock:
            epoch = self._epoch
        value = None
        try:
            value = self._fetch()
        except RateLimitedError:
            state = "rate_limited"
        except (AuthRequiredError, ConfigError):
            state = "unavailable"
        except TransientUpstreamError:
            state = "busy"
        except Exception as exc:  # noqa: BLE001 - never stop the monitor or log credentials
            state = "unavailable"
            logger.debug("quota refresh unavailable (%s)", type(exc).__name__)
        else:
            state = "ready"
        now = time.time()
        with self._lock:
            if epoch != self._epoch or self._stop.is_set():
                return
            if state == "ready":
                self._state = QuotaState(state, value, now, now)
            else:
                self._state = replace(self._state, state=state, checked_at=now)

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._loop, name="nasb-quota", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join(timeout=1)

    def _loop(self) -> None:
        while not self._stop.is_set():
            self._wake.clear()
            self.refresh_once()
            self._wake.wait(self._interval)

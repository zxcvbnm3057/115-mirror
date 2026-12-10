"""Account-wide FIFO request scheduler with exponential backoff.

115 applies account-level access limits that can appear either as HTTP 429 or
as a successful HTTP response carrying a business rate-limit code/message.
Both API and OSS requests for one account share this scheduler so bursts are
serialized (FIFO) and one rate-limited caller pauses the whole account instead
of hammering the service.

Rate-limit retries are safe even for writes: a rate-limited request was not
executed.  After the configured budget the caller receives a
``RateLimitedError`` that the backup engine can checkpoint and resume; it is
not treated as a fatal crash.
"""

from __future__ import annotations

import contextlib
import math
import random
import threading
import time
from collections.abc import Callable, Iterator
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC
from email.utils import parsedate_to_datetime
from typing import TYPE_CHECKING

from app.errors import RateLimitedError, TransientUpstreamError

if TYPE_CHECKING:
    from app.config import Cloud115Settings


def parse_retry_after(value: str | None, *, now: float | None = None) -> float | None:
    """Return seconds for a numeric or HTTP-date Retry-After header."""
    if not value:
        return None
    try:
        seconds = float(value)
    except ValueError:
        try:
            date = parsedate_to_datetime(value)
            if date.tzinfo is None:
                date = date.replace(tzinfo=UTC)
            seconds = date.timestamp() - (time.time() if now is None else now)
        except (ValueError, OverflowError, OSError):
            return None
        return max(0.0, seconds)
    return seconds if math.isfinite(seconds) and seconds >= 0 else None


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    max_attempts: int = 8
    base_delay_seconds: float = 1.0
    max_delay_seconds: float = 60.0
    jitter_seconds: float = 0.25
    min_interval_seconds: float = 0.0

    @classmethod
    def for_cloud_settings(cls, settings: Cloud115Settings) -> RetryPolicy:
        return cls(
            max_attempts=settings.rate_limit_max_attempts,
            base_delay_seconds=settings.rate_limit_base_delay_seconds,
            max_delay_seconds=settings.rate_limit_max_delay_seconds,
            jitter_seconds=settings.rate_limit_jitter_seconds,
            min_interval_seconds=settings.api_min_interval_seconds,
        )

    def delay(self, attempt: int, *, retry_after: float | None = None) -> float:
        try:
            exponential = math.ldexp(self.base_delay_seconds, max(0, attempt))
        except OverflowError:
            exponential = math.inf
        # The cap limits our own backoff, never an applicable server deadline.
        jitter = random.uniform(0.0, max(0.0, self.jitter_seconds))
        delay = max(min(self.max_delay_seconds, exponential + jitter), retry_after or 0.0)
        # Even with zero local backoff and no useful server hint, don't spin.
        return delay if delay > 0 else 1.0


class FifoRequestScheduler:
    """Strict FIFO gate plus a shared cooldown for one 115 account.

    ``slot()`` is deliberately a hard serial gate. In particular, callers
    must record a response's cooldown before releasing the slot so the next
    admitted request sees it.
    """

    def __init__(
        self,
        policy: RetryPolicy | None = None,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.policy = policy or RetryPolicy()
        self._clock = clock
        self._condition = threading.Condition()
        self._next_ticket = 0
        self._serving = 0
        self._cooldown_until = 0.0
        self._last_request_at: float | None = None
        self._fail_fast: ContextVar[bool] = ContextVar("cloud115_fail_fast", default=False)
        self._last_rate_limit: dict[str, str | int | None] | None = None
        self.rate_limit_events = 0
        self.retry_events = 0

    def next_delay(self, attempt: int, *, retry_after: float | None = None) -> float:
        return self.policy.delay(attempt, retry_after=retry_after)

    def penalize(
        self,
        attempt: int,
        *,
        retry_after: float | None = None,
        retry: bool = False,
        endpoint: str | None = None,
        upstream_code: str | int | None = None,
        upstream_status: int | None = None,
    ) -> float:
        """Record a rejection; return seconds until the shared cooldown ends."""
        delay = self.next_delay(attempt, retry_after=retry_after)
        with self._condition:
            now = self._clock()
            self._cooldown_until = max(self._cooldown_until, now + delay)
            self.rate_limit_events += 1
            self.retry_events += int(retry)
            self._last_rate_limit = {
                "endpoint": endpoint,
                "upstream_code": upstream_code,
                "upstream_status": upstream_status,
            }
            self._condition.notify_all()
            return self._cooldown_until - now

    def on_rate_limit(
        self,
        attempt: int,
        *,
        endpoint: str,
        upstream_code: str | int | None,
        upstream_status: int | None,
        retry_after: float | None,
    ) -> None:
        """Within a slot, register a rejection even when not retrying it."""
        fail_fast = self.is_fail_fast
        retry = not fail_fast and attempt + 1 < self.policy.max_attempts
        delay = self.penalize(
            attempt, retry_after=retry_after, retry=retry, endpoint=endpoint,
            upstream_code=upstream_code, upstream_status=upstream_status,
        )
        if not retry:
            message = "115/OSS rate limited"
            if not fail_fast:
                message += " (retry budget exhausted)"
            raise RateLimitedError(
                message, retry_after=delay, upstream_code=upstream_code,
                details={"endpoint": endpoint, "upstream_status": upstream_status},
            )

    def cooldown_remaining(self) -> float:
        """Read the remaining account cooldown without queuing or making I/O."""
        with self._condition:
            return max(0.0, self._cooldown_until - self._clock())

    @property
    def is_fail_fast(self) -> bool:
        return self._fail_fast.get()

    @contextlib.contextmanager
    def fail_fast_on_cooldown(self) -> Iterator[None]:
        """Skip active work and cooldowns, but allow pacing on an idle queue."""
        token = self._fail_fast.set(True)
        try:
            yield
        finally:
            self._fail_fast.reset(token)

    def _eligible_at(self) -> float:
        next_start = self._cooldown_until
        if self._last_request_at is not None:
            next_start = max(next_start, self._last_request_at + self.policy.min_interval_seconds)
        return next_start

    def _check_cooldown(self, now: float) -> None:
        if self._cooldown_until > now:
            details = dict(self._last_rate_limit or {})
            upstream_code = details.pop("upstream_code", None)
            raise RateLimitedError(
                "115/OSS cooldown is active", retry_after=self._cooldown_until - now,
                upstream_code=upstream_code, details=details,
            )

    @contextlib.contextmanager
    def slot(self) -> Iterator[None]:
        fail_fast = self._fail_fast.get()
        with self._condition:
            if fail_fast:
                now = self._clock()
                self._check_cooldown(now)
                if self._next_ticket != self._serving:
                    raise TransientUpstreamError("115/OSS request scheduler is busy")
                if self._eligible_at() - now > 5.0:
                    raise TransientUpstreamError("115/OSS request pacing wait is too long")
            ticket = self._next_ticket
            self._next_ticket += 1
            while ticket != self._serving:
                self._condition.wait()
            try:
                while True:
                    now = self._clock()
                    if fail_fast:
                        self._check_cooldown(now)
                    wait = self._eligible_at() - now
                    if wait <= 0:
                        self._last_request_at = now
                        break
                    self._condition.wait(timeout=min(wait, threading.TIMEOUT_MAX))
            except BaseException:
                self._serving += 1
                self._condition.notify_all()
                raise
        try:
            yield
        finally:
            with self._condition:
                self._serving += 1
                self._condition.notify_all()

    def stats(self) -> dict[str, int | float | dict[str, str | int | None] | None]:
        with self._condition:
            return {
                "rate_limit_events": self.rate_limit_events,
                "retry_events": self.retry_events,
                "queued_tickets": max(0, self._next_ticket - self._serving),
                "cooldown_remaining_seconds": max(0.0, self._cooldown_until - self._clock()),
                "last_rate_limit": dict(self._last_rate_limit) if self._last_rate_limit else None,
            }

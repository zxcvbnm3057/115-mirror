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
import random
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import TypeVar

T = TypeVar("T")


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    max_attempts: int = 8
    base_delay_seconds: float = 1.0
    max_delay_seconds: float = 60.0
    jitter_seconds: float = 0.25
    min_interval_seconds: float = 0.0

    def delay(self, attempt: int, *, retry_after: float | None = None) -> float:
        exponential = min(
            self.max_delay_seconds,
            self.base_delay_seconds * (2 ** max(0, attempt)),
        )
        delay = max(exponential, retry_after or 0.0)
        jitter = random.uniform(0.0, max(0.0, self.jitter_seconds))
        return min(self.max_delay_seconds, delay + jitter)


class FifoRequestScheduler:
    """Strict FIFO gate plus a shared cooldown for one 115 account.

    ``slot()`` is deliberately a hard serial gate.  OSS parts and API calls are
    short-lived requests; uploads stream outside the gate only while the HTTP
    request itself is in flight.  This avoids parallel bursts triggering
    account limits while keeping a single ordered execution queue.
    """

    def __init__(
        self,
        policy: RetryPolicy | None = None,
        *,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.policy = policy or RetryPolicy()
        self._sleep = sleep
        self._clock = clock
        self._condition = threading.Condition()
        self._next_ticket = 0
        self._serving = 0
        self._cooldown_until = 0.0
        self._last_request_at = 0.0
        self.rate_limit_events = 0
        self.retry_events = 0

    def next_delay(self, attempt: int, *, retry_after: float | None = None) -> float:
        return self.policy.delay(attempt, retry_after=retry_after)

    def penalize(
        self, attempt: int, *, retry_after: float | None = None
    ) -> float:
        """Block the whole account for an exponentially increasing delay."""
        delay = self.next_delay(attempt, retry_after=retry_after)
        with self._condition:
            self._cooldown_until = max(
                self._cooldown_until, self._clock() + delay
            )
            self.rate_limit_events += 1
            self._condition.notify_all()
        return delay

    @contextlib.contextmanager
    def slot(self) -> Iterator[None]:
        with self._condition:
            ticket = self._next_ticket
            self._next_ticket += 1
            while True:
                now = self._clock()
                wait_until = max(self._cooldown_until, 0.0)
                if self._serving == ticket and now >= wait_until:
                    if self.policy.min_interval_seconds > 0:
                        earliest = self._last_request_at + self.policy.min_interval_seconds
                        if now < earliest:
                            self._condition.wait(timeout=earliest - now)
                            continue
                    self._last_request_at = now
                    break
                if self._serving == ticket and now < wait_until:
                    self._condition.wait(timeout=wait_until - now)
                else:
                    self._condition.wait(timeout=0.25)
        try:
            yield
        finally:
            with self._condition:
                self._serving += 1
                self._condition.notify_all()

    def stats(self) -> dict[str, int]:
        with self._condition:
            return {
                "rate_limit_events": self.rate_limit_events,
                "retry_events": self.retry_events,
                "queued_tickets": max(0, self._next_ticket - self._serving),
            }

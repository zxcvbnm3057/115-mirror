import threading
import time

import pytest

from app.cloud115.scheduler import FifoRequestScheduler, RetryPolicy, parse_retry_after
from app.errors import RateLimitedError, TransientUpstreamError


def test_policy_exponential_cap_and_retry_after():
    policy = RetryPolicy(
        max_attempts=5,
        base_delay_seconds=1.0,
        max_delay_seconds=8.0,
        jitter_seconds=0.0,
    )
    assert policy.delay(0) == 1.0
    assert policy.delay(1) == 2.0
    assert policy.delay(2) == 4.0
    assert policy.delay(10) == 8.0
    assert policy.delay(0, retry_after=5.0) == 5.0
    assert policy.delay(5, retry_after=120.0) == 120.0


def test_retry_after_formats_and_invalid_values():
    assert parse_retry_after("0.5") == 0.5
    assert parse_retry_after("Thu, 01 Jan 1970 00:01:05 GMT", now=5) == 60
    assert parse_retry_after("Thu, 01 Jan 1970 00:01:05 GMT", now=70) == 0
    for invalid in (None, "", "-1", "nan", "Infinity", "nonsense"):
        assert parse_retry_after(invalid) is None
    assert RetryPolicy(base_delay_seconds=0, max_delay_seconds=0).delay(0, retry_after=0) == 1


def test_fail_fast_does_not_take_ticket_or_bypass_pacing_when_idle():
    scheduler = FifoRequestScheduler(RetryPolicy(min_interval_seconds=0.02))
    with scheduler.slot():
        with (
            scheduler.fail_fast_on_cooldown(),
            pytest.raises(TransientUpstreamError, match="busy"),
            scheduler.slot(),
        ):
            pytest.fail("should not enter while an earlier request holds the FIFO slot")
        assert scheduler.stats()["queued_tickets"] == 1

    with scheduler.fail_fast_on_cooldown():
        with scheduler.slot():
            started = time.monotonic()
        with scheduler.slot():
            assert time.monotonic() - started >= 0.018
    assert scheduler.stats()["queued_tickets"] == 0


def test_fail_fast_observes_existing_cooldown_without_increasing_events():
    now = 10.0
    scheduler = FifoRequestScheduler(RetryPolicy(jitter_seconds=0), clock=lambda: now)
    scheduler.penalize(0, retry_after=100, endpoint="OSS:UploadPart", upstream_code="SlowDown")
    now += 1
    with scheduler.fail_fast_on_cooldown(), pytest.raises(RateLimitedError) as raised, scheduler.slot():
        pytest.fail("should not enter during cooldown")
    assert raised.value.retry_after == 99
    assert raised.value.upstream_code == "SlowDown"
    assert raised.value.details["endpoint"] == "OSS:UploadPart"
    assert scheduler.stats()["rate_limit_events"] == 1
    assert scheduler.stats()["queued_tickets"] == 0
    assert scheduler.cooldown_remaining() == 99


def test_slots_are_serialized():
    scheduler = FifoRequestScheduler(
        RetryPolicy(min_interval_seconds=0.0, jitter_seconds=0.0)
    )
    lock = threading.Lock()
    active = 0
    maximum = 0
    barrier = threading.Barrier(4)

    def worker():
        nonlocal active, maximum
        barrier.wait()
        for _ in range(3):
            with scheduler.slot():
                with lock:
                    active += 1
                    maximum = max(maximum, active)
                time.sleep(0.005)
                with lock:
                    active -= 1

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert maximum == 1


def test_global_cooldown_blocks_next_request():
    scheduler = FifoRequestScheduler(
        RetryPolicy(
            base_delay_seconds=0.05,
            max_delay_seconds=0.2,
            jitter_seconds=0.0,
        )
    )
    scheduler.penalize(0)
    started = time.monotonic()
    with scheduler.slot():
        assert time.monotonic() - started >= 0.045


def test_fifo_order_when_queued_behind_a_holder():
    scheduler = FifoRequestScheduler(
        RetryPolicy(min_interval_seconds=0.0, jitter_seconds=0.0)
    )
    held = threading.Event()
    release = threading.Event()
    order = []
    lock = threading.Lock()

    def holder():
        with scheduler.slot():
            held.set()
            release.wait(2)

    def worker(number):
        with scheduler.slot(), lock:
            order.append(number)

    holding_thread = threading.Thread(target=holder)
    holding_thread.start()
    assert held.wait(1)
    workers = []
    for number in range(3):
        thread = threading.Thread(target=worker, args=(number,))
        thread.start()
        workers.append(thread)
        time.sleep(0.01)
    release.set()
    for thread in workers:
        thread.join()
    holding_thread.join()
    assert order == [0, 1, 2]

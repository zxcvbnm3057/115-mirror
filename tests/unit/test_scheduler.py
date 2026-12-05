import threading
import time

from app.cloud115.scheduler import FifoRequestScheduler, RetryPolicy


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

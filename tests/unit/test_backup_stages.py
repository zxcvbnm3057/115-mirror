from app.backup.stages import (
    AdaptiveUploadQueue,
    StageTracker,
    UploadBufferController,
)


def test_stage_tracker_keeps_four_independent_progresses():
    clock = [0.0]
    tracker = StageTracker(now=lambda: clock[0], window_seconds=60.0)
    tracker.start("SCAN")
    tracker.start("HASH")
    tracker.update("SCAN", add=10, total=100)
    tracker.update("HASH", add=1024, total=4096)
    clock[0] = 1.0
    tracker.update("SCAN", add=20, total=100)
    tracker.update("HASH", add=1024, total=4096)
    tracker.update("PACK", add=512, message="packing")
    tracker.update("UPLOAD", add=256, add_total=2048)
    snapshot = tracker.snapshot()
    assert snapshot["SCAN"]["done"] == 30
    assert snapshot["HASH"]["done"] == 2048
    assert snapshot["PACK"]["done"] == 512
    assert snapshot["UPLOAD"]["done"] == 256
    assert snapshot["UPLOAD"]["total"] == 2048
    assert snapshot["SCAN"]["unit"] == "entries"
    assert snapshot["HASH"]["rate_bps"] == 2048.0
    assert all(set(item) >= {"key", "label", "done", "total", "state"} for item in snapshot.values())
    tracker.finish("SCAN")
    tracker.fail("boom")
    snapshot = tracker.snapshot()
    assert snapshot["SCAN"]["state"] == "done"
    assert snapshot["HASH"]["state"] == "error"
    assert snapshot["UPLOAD"]["state"] == "error"


def test_adaptive_buffer_grows_when_upload_is_fast_and_wait_is_low():
    clock = [0.0]
    buffer = AdaptiveUploadQueue(maxsize=2)
    controller = UploadBufferController(
        buffer,
        min_items=1,
        max_items=16,
        adjust_interval=2.0,
        now=lambda: clock[0],
    )
    controller.record_bytes(60 * 1024 * 1024)
    controller.record_block(1024 * 1024)
    controller.observe_wait(0.1)
    clock[0] = 3.0
    capacity, bps, wait = controller.maybe_adjust()
    assert capacity == 16
    assert bps > 0
    assert wait == 0.1
    assert buffer.maxsize == 16


def test_adaptive_buffer_shrinks_when_queue_wait_is_high():
    clock = [0.0]
    buffer = AdaptiveUploadQueue(maxsize=16)
    controller = UploadBufferController(
        buffer,
        min_items=1,
        max_items=16,
        adjust_interval=2.0,
        now=lambda: clock[0],
    )
    controller.record_bytes(3 * 1024 * 1024)
    controller.record_block(1024 * 1024)
    controller.observe_wait(10.0)
    clock[0] = 3.0
    capacity, _, wait = controller.maybe_adjust()
    assert wait == 10.0
    assert capacity < 16
    assert buffer.maxsize == capacity

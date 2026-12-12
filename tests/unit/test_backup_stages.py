from app.backup.stages import (
    AdaptiveBlockSize,
    ByteUploadQueue,
    SpoolQueue,
    StageTracker,
    UploadBufferController,
    available_cpu_count,
)

MIB = 1024 * 1024


def test_stage_tracker_keeps_independent_pipeline_progress():
    clock = [0.0]
    tracker = StageTracker(now=lambda: clock[0], window_seconds=60.0)
    tracker.start("SCAN_HASH")
    tracker.update("SCAN_HASH", add=4096, message="2 项")
    clock[0] = 1.0
    tracker.update("SCAN_HASH", add=1024, message="3 项")
    tracker.update("PACK", add=512, message="packing")
    tracker.update("UPLOAD", add=256, add_total=2048)
    snapshot = tracker.snapshot()
    assert set(snapshot) == {"SCAN_HASH", "PACK", "UPLOAD"}
    assert snapshot["SCAN_HASH"]["done"] == 5120
    assert snapshot["SCAN_HASH"]["message"] == "3 项"
    assert snapshot["PACK"]["done"] == 512
    assert snapshot["UPLOAD"]["done"] == 256
    assert snapshot["UPLOAD"]["total"] == 2048
    assert snapshot["SCAN_HASH"]["unit"] == "bytes"
    assert snapshot["SCAN_HASH"]["rate_bps"] == 5120.0
    tracker.finish("SCAN_HASH")
    tracker.fail("boom")
    snapshot = tracker.snapshot()
    assert snapshot["SCAN_HASH"]["state"] == "done"
    assert snapshot["PACK"]["state"] == "error"
    assert snapshot["UPLOAD"]["state"] == "error"


def test_byte_buffer_admits_one_oversized_item_and_tracks_bytes():
    buffer = ByteUploadQueue(capacity_bytes=8 * MIB)
    assert buffer.put("large", 16 * MIB)
    assert buffer.buffered_bytes == 16 * MIB
    item, size, _ = buffer.get()
    assert item == "large" and size == 16 * MIB
    assert buffer.buffered_bytes == 0
    buffer.task_done()
    buffer.close()
    assert buffer.get()[0] is None


def test_adaptive_byte_buffer_grows_when_upload_is_fast():
    clock = [0.0]
    buffer = ByteUploadQueue(capacity_bytes=8 * MIB)
    controller = UploadBufferController(
        buffer,
        min_bytes=8 * MIB,
        max_bytes=512 * MIB,
        adjust_interval=2.0,
        now=lambda: clock[0],
    )
    controller.record_bytes(60 * MIB)
    controller.observe_wait(0.1)
    clock[0] = 3.0
    capacity, bps, wait = controller.maybe_adjust()
    assert capacity > 8 * MIB
    assert bps == 20 * MIB
    assert wait == 0.1
    assert buffer.capacity_bytes == capacity


def test_adaptive_byte_buffer_shrinks_when_queue_wait_is_high():
    clock = [0.0]
    buffer = ByteUploadQueue(capacity_bytes=16 * MIB)
    controller = UploadBufferController(
        buffer,
        min_bytes=1 * MIB,
        max_bytes=512 * MIB,
        adjust_interval=2.0,
        now=lambda: clock[0],
    )
    controller.record_bytes(3 * MIB)
    controller.observe_wait(10.0)
    clock[0] = 3.0
    capacity, _, wait = controller.maybe_adjust()
    assert wait == 10.0
    assert capacity < 16 * MIB
    assert buffer.capacity_bytes == capacity


def test_spool_queue_preserves_order_and_cleans_up(tmp_path):
    path = tmp_path / "queue.spool"
    spool = SpoolQueue(path)
    spool.put({"index": 1, "payload": b"a"})
    spool.put({"index": 2, "payload": b"b"})
    spool.finish()
    assert spool.get()["index"] == 1
    assert spool.get()["index"] == 2
    assert spool.get() is None
    spool.close()
    assert not path.exists()


def test_adaptive_block_size_uses_speed_and_latency():
    clock = [0.0]
    blocks = AdaptiveBlockSize(
        min_bytes=1 * MIB,
        max_bytes=256 * MIB,
        adjust_interval=2.0,
        now=lambda: clock[0],
    )
    assert blocks.target_bytes == 256 * MIB
    clock[0] = 3.0
    assert blocks.update(10 * MIB, 0.1) == int(10 * MIB * (2.0 + 0.4))
    clock[0] = 6.0
    assert blocks.update(10 * MIB, 1.0) == int(10 * MIB * (2.0 + 4.0))
    clock[0] = 9.0
    assert blocks.update(0.1 * MIB, 0.0) == 1 * MIB


def test_available_cpu_count_is_positive():
    assert available_cpu_count() >= 1

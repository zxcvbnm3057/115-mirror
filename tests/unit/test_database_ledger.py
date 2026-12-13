"""Ledger tests: tasks, commit evidence, GC, faults, pins and JSON config."""

from __future__ import annotations

from pathlib import Path

import pytest

from app.database.ledger import (
    CatalogCommit,
    GcCandidate,
    LedgerStore,
    RemoteOperation,
    RestoreEntry,
    RestorePin,
    TaskRecord,
)
from app.database.manager import Database
from app.database.schema import (
    GcState,
    OperationOutcome,
    PublishState,
    SwitchState,
    TaskStatus,
)
from app.errors import ConfigError, ConflictError, NotFoundError, ValidationError


@pytest.fixture()
def ledger(tmp_path: Path):
    database = Database(tmp_path / "ledger.db")
    database.ensure_schema()
    store = LedgerStore(database, "repo-1")
    try:
        yield store
    finally:
        database.close()


def test_task_crud_and_listing(ledger: LedgerStore):
    record = TaskRecord(
        task_id="task-1",
        task_type="BACKUP",
        phase="QUEUED",
        status=TaskStatus.QUEUED,
        source_snapshot_guid="guid-1",
        started_at_ns=100,
    )
    assert ledger.create_task(record) == record
    assert ledger.get_task("task-1") == record
    assert ledger.get_task("missing") is None

    updated = ledger.update_task(
        "task-1",
        phase="PROCESSING",
        status=TaskStatus.RUNNING,
        temporary_index_path="/tmp/candidate.db",
    )
    assert updated.phase == "PROCESSING"
    assert updated.status == "RUNNING"
    assert updated.temporary_index_path == "/tmp/candidate.db"

    ledger.create_task(
        task_id="task-2",
        task_type="COMPACT",
        phase="PLANNING",
        status=TaskStatus.COMPLETED,
        started_at_ns=200,
    )
    assert [task.task_id for task in ledger.list_tasks()] == ["task-2", "task-1"]
    assert [task.task_id for task in ledger.list_tasks(status=TaskStatus.RUNNING)] == [
        "task-1"
    ]
    assert ledger.list_tasks(limit=0) == []
    assert [task.task_id for task in ledger.list_tasks(limit=1, offset=1)] == [
        "task-1"
    ]

    with pytest.raises(ConflictError):
        ledger.create_task(record)
    with pytest.raises(NotFoundError):
        ledger.update_task("missing", phase="FAILED")
    with pytest.raises(ValidationError):
        ledger.update_task("task-1", unknown_field=1)
    with pytest.raises(ValidationError):
        LedgerStore(ledger.db, "")


def test_interrupt_running_tasks(ledger: LedgerStore):
    ledger.create_task(
        task_id="queued",
        task_type="BACKUP",
        phase="QUEUED",
        status=TaskStatus.QUEUED,
        started_at_ns=1,
    )
    ledger.create_task(
        task_id="running",
        task_type="BACKUP",
        phase="PROCESSING",
        status=TaskStatus.RUNNING,
        started_at_ns=2,
        error_code=None,
    )
    ledger.create_task(
        task_id="blocked",
        task_type="COMPACT",
        phase="BLOCKED",
        status=TaskStatus.BLOCKED,
        started_at_ns=3,
    )
    ledger.create_task(
        task_id="done",
        task_type="BACKUP",
        phase="COMPLETED",
        status=TaskStatus.COMPLETED,
        started_at_ns=4,
        finished_at_ns=5,
    )

    abandoned = ledger.interrupt_running_tasks(now_ns=999)
    assert {task.task_id for task in abandoned} == {"running", "blocked"}
    assert all(task.status == TaskStatus.ABANDONED for task in abandoned)
    assert all(task.finished_at_ns == 999 for task in abandoned)
    assert all(task.error_code == "INTERRUPTED" for task in abandoned)
    assert ledger.interrupt_running_tasks(now_ns=1000) == []

    assert ledger.get_task("done").status == TaskStatus.COMPLETED
    assert ledger.get_task("done").finished_at_ns == 5
    assert ledger.get_task("queued").status == TaskStatus.QUEUED
    assert ledger.get_task("running").status == TaskStatus.ABANDONED
    assert ledger.get_task("running").error_message == "process restarted"


def test_catalog_commits(ledger: LedgerStore):
    first = CatalogCommit(
        commit_id="commit-1",
        task_id="task-1",
        generation=1,
        catalog_object_id="cat-1",
        catalog_sha1="sha-1",
        catalog_digest="digest-1",
        sqlite_backup_object_id="backup-1",
        publish_state=PublishState.INTENT,
        index_switch_state=SwitchState.PENDING,
    )
    assert ledger.record_commit(first) == first
    assert ledger.latest_commit() == first
    assert ledger.commit_by_generation(1) == first
    assert ledger.commit_by_generation(99) is None
    assert ledger.list_commits() == [first]

    second = ledger.record_commit(
        commit_id="commit-2",
        task_id="task-2",
        generation=2,
        publish_state=PublishState.PUBLISHED,
        index_switch_state=SwitchState.SWITCHED,
    )
    assert second.commit_id == "commit-2"
    assert [commit.commit_id for commit in ledger.list_commits()] == [
        "commit-2",
        "commit-1",
    ]
    assert ledger.latest_commit().commit_id == "commit-2"

    updated = ledger.update_commit(
        "commit-1",
        publish_state=PublishState.PUBLISHED,
        index_switch_state=SwitchState.SWITCHED,
        catalog_digest="digest-2",
    )
    assert updated.publish_state == "PUBLISHED"
    assert updated.catalog_digest == "digest-2"
    with pytest.raises(ConflictError):
        ledger.record_commit(first)
    with pytest.raises(NotFoundError):
        ledger.update_commit("missing", generation=3)
    with pytest.raises(ValidationError):
        ledger.update_commit("commit-1", nope=1)


def test_remote_operations(ledger: LedgerStore):
    operation = RemoteOperation(
        operation_id="op-1",
        operation_type="UPLOAD",
        task_id="task-1",
        object_id="object-1",
        remote_parent_id="parent-1",
        remote_name="one.bin",
        expected_size=10,
        expected_sha1="sha-1",
        oss_bucket="bucket",
        oss_object_key="key",
        outcome=OperationOutcome.PENDING,
    )
    assert ledger.record_operation(operation) == operation
    assert ledger.get_operation("op-1") == operation
    assert ledger.list_pending_operations() == [operation]

    updated = ledger.update_operation_outcome(
        "op-1", OperationOutcome.UNCERTAIN, remote_file_id="file-1"
    )
    assert updated.outcome == "UNCERTAIN"
    assert updated.remote_file_id == "file-1"
    assert [item.operation_id for item in ledger.list_pending_operations()] == ["op-1"]

    finished = ledger.update_operation_outcome("op-1", OperationOutcome.SUCCEEDED)
    assert finished.outcome == "SUCCEEDED"
    assert ledger.list_pending_operations() == []
    assert ledger.record_operation(
        operation_id="op-2", operation_type="DELETE"
    ).outcome == "PENDING"
    assert [item.operation_id for item in ledger.list_pending_operations()] == ["op-2"]

    with pytest.raises(ConflictError):
        ledger.record_operation(operation)
    with pytest.raises(NotFoundError):
        ledger.update_operation_outcome("missing", OperationOutcome.FAILED)


def test_gc_candidates(ledger: LedgerStore):
    candidate = GcCandidate(
        object_id="object-1",
        remote_file_id="file-1",
        remote_parent_id="parent-1",
        reason="retired",
        state=GcState.CANDIDATE,
        discovered_at_ns=10,
    )
    assert ledger.upsert_gc_candidate(candidate) == candidate
    assert ledger.get_gc_candidate("object-1") == candidate
    assert ledger.list_gc_candidates() == [candidate]

    ledger.upsert_gc_candidate(
        object_id="object-2",
        state=GcState.WAITING_WINDOW,
        discovered_at_ns=5,
    )
    assert [item.object_id for item in ledger.list_gc_candidates()] == [
        "object-2",
        "object-1",
    ]
    assert [
        item.object_id
        for item in ledger.list_gc_candidates(state=GcState.CANDIDATE)
    ] == ["object-1"]
    assert ledger.list_gc_candidates(limit=1) == [
        ledger.get_gc_candidate("object-2")
    ]
    assert ledger.list_gc_candidates(limit=0) == []

    updated = ledger.update_gc_candidate(
        "object-1",
        state=GcState.WAIT_DELETE_CONFIRMATION,
        attempts=3,
        last_error="timeout",
        next_attempt_ns=100,
        confirmed_at_ns=50,
    )
    assert updated.state == "WAIT_DELETE_CONFIRMATION"
    assert updated.attempts == 3
    assert updated.last_error == "timeout"

    # Re-upserting must not reset the attempt counter or discovery time.
    again = ledger.upsert_gc_candidate(
        GcCandidate("object-1", state=GcState.DELETING, discovered_at_ns=999)
    )
    assert again.attempts == 3
    assert again.discovered_at_ns == 10
    assert again.state == "DELETING"

    assert ledger.delete_gc_candidate("object-1") is True
    assert ledger.delete_gc_candidate("object-1") is False
    with pytest.raises(NotFoundError):
        ledger.update_gc_candidate("missing", state=GcState.FAILED)


def test_object_faults(ledger: LedgerStore):
    fault = ledger.record_fault("object-1", "MISSING", detected_at_ns=10)
    assert fault.object_id == "object-1"
    assert fault.fault_code == "MISSING"
    assert fault.resolved_at_ns is None
    assert ledger.get_fault("object-1") == fault
    assert ledger.active_faults() == [fault]

    # Re-detection updates the code and clears a previous resolution.
    assert ledger.resolve_fault("object-1", resolved_at_ns=20) is True
    assert ledger.active_faults() == []
    re_detected = ledger.record_fault("object-1", "CORRUPT", detected_at_ns=30)
    assert re_detected.fault_code == "CORRUPT"
    assert re_detected.resolved_at_ns is None
    assert len(ledger.active_faults()) == 1

    assert ledger.resolve_fault("missing") is False
    with pytest.raises(ValidationError):
        ledger.record_fault("", "MISSING")
    with pytest.raises(TypeError):
        ledger.record_fault("object-1", "MISSING", unexpected=True)


def test_restore_pins_and_entries(ledger: LedgerStore):
    pin = RestorePin(
        pin_id="pin-1", task_id="task-1", reason="restore", created_at_ns=10
    )
    assert ledger.create_pin(pin) == pin
    assert ledger.active_pins() == [pin]
    ledger.create_pin(pin_id="pin-2", task_id="task-2", created_at_ns=20)
    assert [item.pin_id for item in ledger.active_pins()] == ["pin-1", "pin-2"]

    assert ledger.release_pin("pin-1", released_at_ns=30) is True
    assert ledger.release_pin("pin-1", released_at_ns=40) is False
    assert [item.pin_id for item in ledger.active_pins()] == ["pin-2"]
    assert ledger.release_pin("missing") is False
    with pytest.raises(ConflictError):
        ledger.create_pin(pin)

    entry = RestoreEntry(
        entry_id="entry-1",
        pin_id="pin-2",
        snapshot_id="snap-1",
        relative_path=b"/a",
        expected_sha1="sha-1",
        expected_size=10,
        state="PENDING",
        updated_at_ns=10,
    )
    assert ledger.add_restore_entry(entry) == entry
    assert ledger.get_restore_entry("entry-1") == entry
    assert ledger.restore_entries_for_pin("pin-2") == [entry]
    assert ledger.restore_entries_for_pin("pin-1") == []

    updated = ledger.update_restore_entry(
        "entry-1", state="DONE", expected_size=11, updated_at_ns=20
    )
    assert updated.state == "DONE"
    assert updated.expected_size == 11
    with pytest.raises(ConflictError):
        ledger.add_restore_entry(entry)
    with pytest.raises(NotFoundError):
        ledger.update_restore_entry("missing", state="DONE")


def test_config_json_roundtrip_and_typed_helpers(ledger: LedgerStore):
    assert ledger.get_config("missing") is None
    assert ledger.get_config("missing", 42) == 42
    ledger.set_config("schedule_cron", "0 3 * * *")
    ledger.set_config("max_remote_snapshots", 7)
    ledger.set_config("nested", {"a": [1, 2, 3], "b": None, "u": "héllo"})
    ledger.set_config("flag", True)

    assert ledger.get_config("max_remote_snapshots") == 7
    assert ledger.get_config("nested") == {"a": [1, 2, 3], "b": None, "u": "héllo"}
    assert ledger.get_config("flag") is True
    assert ledger.max_remote_snapshots() == 7
    assert ledger.schedule_cron() == "0 3 * * *"

    all_config = ledger.all_config()
    assert all_config["flag"] is True
    assert all_config["nested"]["u"] == "héllo"
    assert "missing" not in all_config

    # Setting a value replaces the previous JSON document.
    ledger.set_config("max_remote_snapshots", 3)
    assert ledger.max_remote_snapshots() == 3

    ledger.set_max_remote_snapshots(None)
    assert ledger.max_remote_snapshots() is None
    ledger.set_max_remote_snapshots(1)
    assert ledger.max_remote_snapshots() == 1
    with pytest.raises(ConfigError):
        ledger.set_max_remote_snapshots(0)
    ledger.set_config("max_remote_snapshots", "not-an-int")
    with pytest.raises(ConfigError):
        ledger.max_remote_snapshots()

    ledger.set_schedule_cron("15 4 * * 1")
    assert ledger.schedule_cron() == "15 4 * * 1"
    with pytest.raises(ConfigError):
        ledger.set_schedule_cron("")
    ledger.set_config("schedule_cron", 5)
    with pytest.raises(ConfigError):
        ledger.schedule_cron()

    ledger.set_schedule_utc_offset_minutes(-480)
    assert ledger.schedule_utc_offset_minutes() == -480
    with pytest.raises(ConfigError):
        ledger.set_schedule_utc_offset_minutes(True)

    ledger.set_upload_queue_max_items(32)
    assert ledger.upload_queue_max_items() == 32
    with pytest.raises(ConfigError):
        ledger.set_upload_queue_max_items(0)

    # Corrupt JSON is tolerated by readers instead of crashing the UI.
    ledger.set_config("bad", {"ok": 1})
    ledger.db.execute(
        'UPDATE repository_config SET value_json = ? '
        'WHERE repo_id = ? AND "key" = ?',
        ("{not json", "repo-1", "bad"),
    )
    assert ledger.get_config("bad", "fallback") == "fallback"
    assert ledger.all_config()["bad"] is None

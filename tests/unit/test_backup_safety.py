from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from app.backup.engine import BackupExecutor
from app.errors import ValidationError
from app.snapshot.zfs import SnapshotInfo


def test_no_key_blocks_before_accessing_backup_state():
    # The guard must run before filesystem, ZFS, ledger, or cloud work.
    executor = object.__new__(BackupExecutor)
    executor.repo_key = None
    with pytest.raises(ValidationError, match="repository key"):
        executor.run()


def test_cleanup_only_deletes_older_ledger_owned_snapshot():
    executor = object.__new__(BackupExecutor)
    executor.dataset = "tank/source"
    executor.expected_dataset_guid = "dataset-guid"
    executor.settings = SimpleNamespace(
        zfs=SimpleNamespace(snapshot_prefix="s115"),
    )
    executor.ledger = Mock()
    executor.zfs = Mock()
    executor.zfs.dataset_guid.return_value = executor.expected_dataset_guid

    def snapshot(n, *, dataset=executor.dataset, guid=None):
        name = f"s115-{n:016x}-20261206T0100{n:02d}Z"
        return SnapshotInfo(dataset, name, f"{dataset}@{name}", guid or str(n), n)

    old, previous, current = [snapshot(n) for n in range(1, 4)]
    other_repo = snapshot(4)
    replaced = snapshot(5, guid="replacement")
    different_dataset = snapshot(6, dataset="tank/other")
    abandoned = snapshot(7)
    recorded = {f"{n:016x}": str(n) for n in (1, 2, 3, 5, 6, 7)}

    def task(task_id):
        if task_id in recorded:
            return SimpleNamespace(
                task_type="BACKUP",
                source_snapshot_guid=recorded[task_id],
                status="ABANDONED" if recorded[task_id] == abandoned.guid else "COMPLETED",
            )
        return None

    executor.ledger.get_task.side_effect = task
    executor.zfs.list_snapshots.return_value = [
        old, previous, current, other_repo, replaced, different_dataset, abandoned,
    ]
    executor._cleanup_old_snapshots(current.name)
    assert executor.zfs.cleanup_snapshot.call_args_list == [
        call(old, expected_guid=old.guid, require_hold=True),
        call(abandoned, expected_guid=abandoned.guid, require_hold=True),
    ]

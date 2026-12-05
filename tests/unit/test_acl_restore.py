import os
import stat
import struct

import pytest

from app.backup.acl import POSIX_ACCESS, POSIX_DEFAULT, read_acl
from app.backup.scanner import SnapshotScanner
from app.database.index import EntryVersion, IndexStore, SnapshotRecord
from app.database.manager import Database
from app.restore.engine import RestoreExecutor


def _posix_acl() -> bytes:
    return (
        struct.pack("<I", 2)
        + struct.pack("<HHI", 0x01, 6, 0xFFFFFFFF)  # user_obj rw-
        + struct.pack("<HHI", 0x04, 4, 0xFFFFFFFF)  # group_obj r--
        + struct.pack("<HHI", 0x10, 4, 0xFFFFFFFF)  # mask r--
        + struct.pack("<HHI", 0x20, 0, 0xFFFFFFFF)  # other ---
    )


def _supports_xattrs(path) -> bool:
    try:
        os.setxattr(path, POSIX_ACCESS, _posix_acl(), follow_symlinks=False)
        return True
    except OSError:
        return False


def test_scanner_captures_posix_acl_and_restore_applies_it(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    file_path = source / "file"
    file_path.write_bytes(b"acl")
    if not _supports_xattrs(file_path):
        pytest.skip("filesystem has no POSIX ACL xattr support")
    os.setxattr(file_path, POSIX_ACCESS, _posix_acl(), follow_symlinks=False)
    directory = source / "dir"
    directory.mkdir()
    os.setxattr(directory, POSIX_ACCESS, _posix_acl(), follow_symlinks=False)
    os.setxattr(directory, POSIX_DEFAULT, _posix_acl(), follow_symlinks=False)
    scanner = SnapshotScanner(source)
    entries = {entry.path: entry for entry in scanner.scan()}
    assert entries[b"/file"].acl_type == "POSIX"
    assert entries[b"/dir"].acl_type == "POSIX"
    assert entries[b"/dir"].acl_blob

    db = Database(tmp_path / "acl-index.sqlite")
    db.ensure_schema()
    index = IndexStore(db, "acl")
    index.initialize(source_dataset_guid="g")
    path = index.get_or_create_path(b"/file")
    version = EntryVersion(
        entry_version_id="v1",
        path_id=path,
        entry_type="FILE",
        mode=0o640,
        uid=os.getuid(),
        gid=os.getgid(),
        mtime_ns=1,
        acl_type=entries[b"/file"].acl_type,
        acl_blob=entries[b"/file"].acl_blob,
    )
    index.insert_entry_versions([version])
    index.insert_snapshot(
        SnapshotRecord(
            snapshot_id="s1",
            commit_order=1,
            source_snapshot_guid="g",
            source_created_at_ns=1,
            parent_snapshot_id=None,
            snapshot_type="BASE",
        ),
        [(b"/file", "UPSERT", "v1")],
    )
    target = tmp_path / "target" / "file"
    report = RestoreExecutor(
        index=index,
        storage=None,
        repository_key=None,
        target_root=tmp_path / "target",
        apply_owner=True,
    ).restore("s1")
    assert report.failures == ()
    current = read_acl(target, is_dir=False)
    assert current.acl_type == "POSIX"
    assert current.blob == entries[b"/file"].acl_blob
    assert stat.S_IMODE(target.stat().st_mode) == 0o640


def test_root_mode_clears_acl_and_forces_0755(tmp_path):
    db = Database(tmp_path / "root-index.sqlite")
    db.ensure_schema()
    index = IndexStore(db, "acl")
    index.initialize(source_dataset_guid="g")
    path = index.get_or_create_path(b"/file")
    index.insert_entry_versions([
        EntryVersion(
            entry_version_id="v1",
            path_id=path,
            entry_type="FILE",
            mode=0o600,
            uid=1234,
            gid=5678,
            mtime_ns=1,
            acl_type="NONE",
        )
    ])
    index.insert_snapshot(
        SnapshotRecord(
            snapshot_id="s1", commit_order=1, source_snapshot_guid="g",
            source_created_at_ns=1, parent_snapshot_id=None, snapshot_type="BASE",
        ),
        [(b"/file", "UPSERT", "v1")],
    )
    target_dir = tmp_path / "target"
    report = RestoreExecutor(
        index=index,
        storage=None,
        repository_key=None,
        target_root=target_dir,
        apply_owner=True,
        root_mode=True,
    ).restore("s1")
    assert report.failures == ()
    file_path = target_dir / "file"
    assert stat.S_IMODE(file_path.stat().st_mode) == 0o755
    assert file_path.stat().st_uid == 0
    assert read_acl(file_path, is_dir=False).acl_type == "NONE"

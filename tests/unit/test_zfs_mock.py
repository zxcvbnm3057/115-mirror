"""End-to-end tests for the in-memory ZFS backend (no ZFS required)."""

from __future__ import annotations

from pathlib import Path

import pytest

from app.config import ZfsSettings
from app.errors import ValidationError, ZfsEnvironmentError, ZfsError
from app.snapshot import (
    MockZfsRunner,
    ZfsAdapter,
    ZfsCommandError,
    ZfsDiffParseError,
    ZfsDiffType,
    ZfsPathError,
    escape_zfs_path,
    parse_zfs_diff,
)

DATASET = "tank/data"
BINARY = "/sbin/zfs"


def make_runner(tmp_path: Path, *, mountpoint: Path | None = None, snapdir: str = "hidden") -> MockZfsRunner:
    runner = MockZfsRunner()
    runner.set_dataset(
        DATASET,
        mountpoint=mountpoint or tmp_path / "mnt",
        guid="424242",
        snapdir=snapdir,
    )
    return runner


def make_adapter(runner: MockZfsRunner, tmp_path: Path) -> ZfsAdapter:
    return ZfsAdapter(
        ZfsSettings(dataset=DATASET, mock=True),
        runner=runner,
        device_path=tmp_path / "missing-device",
    )


def test_environment_ok_without_device(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    adapter = make_adapter(runner, tmp_path)
    env = adapter.check_environment()
    assert env.ok is True
    assert env.problems == ()
    assert env.device_present is True
    assert env.dataset_guid == "424242"
    assert env.mountpoint == str(tmp_path / "mnt")
    assert env.snapdir == "hidden"
    assert env.snapshot_dir_readable is True
    assert env.zfs_version.startswith("zfs-")
    runner.cleanup()


def test_adapter_auto_creates_mock_runner(tmp_path: Path) -> None:
    adapter = ZfsAdapter(ZfsSettings(dataset=DATASET, mock=True))
    assert isinstance(adapter.runner, MockZfsRunner)
    env = adapter.check_environment()
    assert env.ok is True
    mountpoint = Path(env.mountpoint or "")
    assert (mountpoint / ".zfs" / "snapshot").is_dir()
    adapter.runner.cleanup()
    assert not mountpoint.exists()


def test_snapshot_diff_end_to_end(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    runner.set_live_tree(
        DATASET,
        {
            b"keep.txt": b"same",
            b"modify.txt": b"before",
            b"dir/remove.bin": b"old",
        },
    )
    adapter = make_adapter(runner, tmp_path)
    first = adapter.create_and_hold("s115-task-20260101T000000Z")
    assert first.holds == ("nasbackup",)
    assert adapter.verify_snapshot_readable(first.name)
    assert (
        adapter.snapshot_mount_path(first.name, subdir=b"modify.txt").read_bytes()
        == b"before"
    )

    runner.set_live_tree(
        DATASET,
        {
            b"keep.txt": b"same",
            b"modify.txt": b"after",
            b"dir/add.bin": b"new",
            b"space name": b"x",
            b"back\\slash": b"y",
            b"non\xffascii": b"z",
        },
    )
    second = adapter.create_and_hold("s115-task-20260102T000000Z")
    entries = adapter.diff(first, second)
    kinds = {
        adapter.relative_path(entry.path): entry.kind
        for entry in entries
        if entry.kind is not ZfsDiffType.RENAMED
    }
    assert kinds[b"modify.txt"] is ZfsDiffType.MODIFIED
    assert kinds[b"dir/remove.bin"] is ZfsDiffType.REMOVED
    assert kinds[b"dir/add.bin"] is ZfsDiffType.ADDED
    assert kinds[b"space name"] is ZfsDiffType.ADDED
    assert kinds[b"back\\slash"] is ZfsDiffType.ADDED
    assert kinds[b"non\xffascii"] is ZfsDiffType.ADDED
    assert b"keep.txt" not in kinds
    assert adapter.snapshot_mount_path(second.name, subdir=b"dir/add.bin").read_bytes() == b"new"

    names = [snapshot.name for snapshot in adapter.list_snapshots("s115-")]
    assert names == [first.name, second.name]
    assert adapter.holds(second.full_name)["nasbackup"]

    runner.cleanup()


def test_escaped_paths_roundtrip_through_mock_diff(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    weird = {
        b"space name": b"a",
        b"back\\slash": b"b",
        b"non\xffascii": b"c",
        b"tab\tname": b"d",
        b"line\nbreak": b"e",
    }
    runner.set_live_tree(DATASET, weird)
    adapter = make_adapter(runner, tmp_path)
    first = adapter.create_snapshot("s1")
    runner.set_live_tree(DATASET, {})
    second = adapter.create_snapshot("s2")
    entries = adapter.diff(first, second)
    removed = {adapter.relative_path(entry.path) for entry in entries}
    assert removed == set(weird)
    assert all(entry.kind is ZfsDiffType.REMOVED for entry in entries)
    runner.cleanup()


def test_escape_function_and_parser_agree() -> None:
    raw = b"space \\ \xff\t"
    escaped = escape_zfs_path(raw)
    assert b"\\0040o" in escaped
    assert b"\xff" not in escaped  # non-ASCII bytes are escaped
    entries = parse_zfs_diff(b"+\tF\t/" + escaped + b"\n")
    assert entries[0].path == b"/" + raw


def test_diff_override_can_force_rename(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    adapter = make_adapter(runner, tmp_path)
    first = adapter.create_snapshot("s1")
    second = adapter.create_snapshot("s2")
    mount = str(tmp_path / "mnt").encode()
    runner.set_diff_result(
        DATASET,
        first.name,
        second.name,
        b"R\tF\t" + mount + b"/old\t" + mount + b"/new\n",
    )
    entries = adapter.diff(first, second)
    assert entries[0].kind is ZfsDiffType.RENAMED
    assert adapter.relative_path(entries[0].path) == b"old"
    assert adapter.relative_path(entries[0].new_path or b"") == b"new"
    runner.cleanup()


def test_diff_override_can_force_parse_failure(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    adapter = make_adapter(runner, tmp_path)
    first = adapter.create_snapshot("s1")
    second = adapter.create_snapshot("s2")
    runner.set_diff_result(DATASET, first.name, second.name, b"garbage\n")
    with pytest.raises(ZfsDiffParseError):
        adapter.diff(first, second)
    runner.cleanup()


def test_snapdir_disabled_end_to_end(tmp_path: Path) -> None:
    runner = make_runner(tmp_path, snapdir="disabled")
    adapter = make_adapter(runner, tmp_path)
    env = adapter.check_environment()
    assert env.ok is False
    assert any("snapdir=disabled" in problem for problem in env.problems)

    info = adapter.create_snapshot("s1")
    assert (tmp_path / "mnt" / ".zfs" / "snapshot" / "s1").exists() is False
    with pytest.raises(ZfsEnvironmentError):
        adapter.snapshot_mount_path(info.name)
    runner.cleanup()


def test_foreign_hold_blocks_destroy_until_released(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    adapter = make_adapter(runner, tmp_path)
    info = adapter.create_snapshot("s1")
    adapter.hold(info.full_name, "other")

    with pytest.raises(ZfsError) as excinfo:
        adapter.destroy_snapshot(info, require_ours=False)
    assert "holds" in excinfo.value.message
    assert adapter.get_snapshot("s1") is not None

    with pytest.raises(ZfsError):
        adapter.release(info.full_name, "other")
    adapter.release(info.full_name, "other", allow_foreign=True)
    adapter.destroy_snapshot(info, require_ours=False)
    assert adapter.get_snapshot("s1") is None
    runner.cleanup()


def test_cleanup_snapshot_releases_own_hold(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    runner.set_live_tree(DATASET, {b"file": b"data"})
    adapter = make_adapter(runner, tmp_path)
    info = adapter.create_and_hold("s1")
    mount_dir = tmp_path / "mnt" / ".zfs" / "snapshot" / "s1"
    assert mount_dir.is_dir()
    adapter.cleanup_snapshot(info)
    assert adapter.get_snapshot("s1") is None
    assert not mount_dir.exists()
    runner.cleanup()


def test_destroy_while_held_is_refused(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    adapter = make_adapter(runner, tmp_path)
    info = adapter.create_and_hold("s1")
    with pytest.raises(ZfsError) as excinfo:
        adapter.destroy_snapshot(info)
    assert "release" in excinfo.value.message
    assert adapter.get_snapshot("s1") is not None
    runner.cleanup()


def test_recursive_destroy_rejected_by_mock(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    create = runner.run([BINARY, "snapshot", f"{DATASET}@s1"])
    assert create.returncode == 0
    recursive = runner.run([BINARY, "destroy", "-r", f"{DATASET}@s1"])
    assert recursive.returncode != 0
    assert b"recursive" in recursive.stderr
    assert runner.run([BINARY, "list", "-t", "snapshot", DATASET]).stdout
    runner.cleanup()


def test_duplicate_snapshot_name_fails(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    adapter = make_adapter(runner, tmp_path)
    adapter.create_snapshot("s1")
    with pytest.raises(ZfsCommandError):
        adapter.create_snapshot("s1")
    runner.cleanup()


def test_snapshot_tree_override_and_materialize(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    runner.set_live_tree(DATASET, {b"a": b"1"})
    adapter = make_adapter(runner, tmp_path)
    info = adapter.create_snapshot("s1")
    assert (
        adapter.snapshot_mount_path(info.name, subdir=b"a").read_bytes() == b"1"
    )
    runner.set_snapshot_tree(DATASET, "s1", {b"a": b"2", b"b": b"3"})
    assert (
        adapter.snapshot_mount_path(info.name, subdir=b"a").read_bytes() == b"2"
    )
    custom = tmp_path / "custom-root"
    target = runner.materialize(DATASET, "s1", root=custom)
    assert target == custom
    assert (custom / "b").read_bytes() == b"3"
    runner.cleanup()


def test_ensure_hold_is_idempotent_with_mock(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    adapter = make_adapter(runner, tmp_path)
    info = adapter.create_snapshot("s1")
    adapter.ensure_hold(info.full_name)
    adapter.ensure_hold(info.full_name)
    assert adapter.holds(info.full_name)["nasbackup"]
    runner.cleanup()


def test_mock_properties_and_unknown_dataset(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    adapter = make_adapter(runner, tmp_path)
    assert adapter.dataset_guid() == "424242"
    assert adapter.get_property(DATASET, "snapdir") == "hidden"
    assert adapter.get_property(DATASET, "mountpoint") == str(tmp_path / "mnt")
    assert adapter.list_snapshots() == []
    with pytest.raises(KeyError):
        runner.set_live_tree("tank/other", {})
    other = ZfsAdapter(
        ZfsSettings(dataset="tank/other", mock=True), runner=runner
    )
    with pytest.raises(ZfsError):
        other.dataset_guid()
    runner.cleanup()


def test_mock_rejects_invalid_fixture_values(tmp_path: Path) -> None:
    runner = MockZfsRunner()
    with pytest.raises(ValueError):
        runner.set_dataset(DATASET, mountpoint=tmp_path / "mnt", snapdir="bogus")
    with pytest.raises(ValueError):
        runner.set_dataset("", mountpoint=tmp_path / "mnt")
    runner.set_dataset(DATASET, mountpoint=tmp_path / "mnt")
    with pytest.raises(ValueError):
        runner.set_live_tree(DATASET, {b"/absolute": b"x"})
    with pytest.raises(ValueError):
        runner.set_live_tree(DATASET, {b"a/../b": b"x"})
    with pytest.raises(ValueError):
        runner.set_live_tree(DATASET, {b"a": "text"})  # type: ignore[dict-item]
    runner.cleanup()


def test_mock_invalid_snapshot_names_fail_cleanly(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    for bad in [f"{DATASET}@", "@s1", "other@x"]:
        result = runner.run([BINARY, "snapshot", bad])
        assert result.returncode != 0
    with pytest.raises(ValidationError):
        make_adapter(runner, tmp_path).create_snapshot("a/b")
    runner.cleanup()


def test_list_datasets_and_live_subdirectories(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    runner.set_dataset("tank/other", mountpoint=tmp_path / "other")
    adapter = make_adapter(runner, tmp_path)
    assert adapter.list_datasets() == ["tank/data", "tank/other"]
    root = Path(adapter.dataset_mount_path())
    (root / "photos" / "2026").mkdir(parents=True)
    (root / "readme.txt").write_text("file, not a directory")
    (root / "linked").symlink_to(root / "photos")
    assert adapter.list_subdirectories() == ["photos"]
    nested = adapter.dataset_mount_path(subdir="photos")
    assert nested == root / "photos"
    with pytest.raises(ZfsPathError):
        adapter.dataset_mount_path(subdir="../escape")
    runner.cleanup()

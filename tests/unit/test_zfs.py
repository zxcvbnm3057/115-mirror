"""Tests for the local ZFS CLI adapter (requirements 2.1, 2.2, 3.3)."""

from __future__ import annotations

import shutil
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

from app.config import ZfsSettings
from app.errors import ValidationError, ZfsEnvironmentError, ZfsError, ZfsHoldError
from app.snapshot import (
    CommandResult,
    SnapshotInfo,
    SubprocessRunner,
    ZfsAdapter,
    ZfsCommandError,
    ZfsDiffParseError,
    ZfsDiffType,
    ZfsPathError,
    parse_zfs_diff,
    parse_zfs_holds,
    snapshot_name,
    unescape_zfs_path,
    validate_dataset,
    validate_hold_tag,
    validate_snapshot_component,
)

BINARY = "/sbin/zfs"
DATASET = "tank/data"
MOUNT = "/mnt/tank/data"


class FakeRunner:
    """Deterministic runner: queues responses per ``zfs`` argument suffix."""

    def __init__(self) -> None:
        self.calls: list[tuple[tuple[str, ...], float | None]] = []
        self._responses: dict[tuple[str, ...], list[tuple[int, bytes, bytes]]] = {}

    def expect(
        self,
        *args: str,
        stdout: bytes = b"",
        stderr: bytes = b"",
        returncode: int = 0,
    ) -> FakeRunner:
        self._responses.setdefault(tuple(args), []).append(
            (returncode, stdout, stderr)
        )
        return self

    def run(
        self, argv, *, timeout: float | None = None
    ) -> CommandResult:  # type: ignore[override]
        args = tuple(str(arg) for arg in argv)
        self.calls.append((args, timeout))
        key = args[1:] if args and args[0] == BINARY else args
        queue = self._responses.get(key)
        if not queue:
            raise AssertionError(f"unexpected zfs command: {args!r}")
        # Reuse the last queued response once the queue is drained.
        returncode, stdout, stderr = queue.pop(0) if len(queue) > 1 else queue[0]
        return CommandResult(
            argv=args, returncode=returncode, stdout=stdout, stderr=stderr
        )

    def suffixes(self) -> list[tuple[str, ...]]:
        return [argv[1:] for argv, _ in self.calls]


def make_adapter(
    runner: FakeRunner,
    *,
    dataset: str = DATASET,
    device_path: Path = Path("/dev/zfs"),
    **settings: object,
) -> ZfsAdapter:
    return ZfsAdapter(
        ZfsSettings(dataset=dataset, **settings),
        runner=runner,
        device_path=device_path,
    )


def snapshot_line(name: str, guid: str = "987", creation: int = 1_700_000_000) -> bytes:
    return f"{name}\t{guid}\t{creation}\n".encode()


# ---------------------------------------------------------------------------
# diff parsing
# ---------------------------------------------------------------------------


def test_parse_diff_all_change_types_and_escapes() -> None:
    stdout = (
        b"+\tF\t/pool/data/new\\0040ofile\n"
        b"-\t/\t/pool/data/olddir\n"
        b"M\tF\t/pool/data/linked\t(+1)\n"
        b"R\tF\t/pool/data/oldname\t/pool/data/newname\n"
        b"M\tF\t/pool/data/n\\0377o\n"
        b"+\tF\t/pool/data/back\\0134oslash\n"
        b"+\tF\t/pool/data/tab\\0011opath\n"
    )
    entries = parse_zfs_diff(stdout)
    assert [entry.kind for entry in entries] == [
        ZfsDiffType.ADDED,
        ZfsDiffType.REMOVED,
        ZfsDiffType.MODIFIED,
        ZfsDiffType.RENAMED,
        ZfsDiffType.MODIFIED,
        ZfsDiffType.ADDED,
        ZfsDiffType.ADDED,
    ]
    assert entries[0].path == b"/pool/data/new file"
    assert entries[0].file_type == "F"
    assert entries[1].file_type == "/"
    assert entries[2].link_delta == 1
    assert entries[3].new_path == b"/pool/data/newname"
    assert entries[3].link_delta is None
    assert entries[4].path == b"/pool/data/n\xff"
    assert entries[5].path == b"/pool/data/back\\slash"
    assert entries[6].path == b"/pool/data/tab\tpath"
    assert entries[2].raw == b"M\tF\t/pool/data/linked\t(+1)"
    assert all(entry.new_path is None for entry in entries if entry.kind is not ZfsDiffType.RENAMED)


def test_parse_diff_legacy_without_file_type() -> None:
    entries = parse_zfs_diff(
        b"+\t/pool/x\nR\t/pool/a\t/pool/b\nM\t/pool/f\t(-2)\n"
    )
    assert entries[0].file_type is None
    assert entries[0].path == b"/pool/x"
    assert entries[1].new_path == b"/pool/b"
    assert entries[2].link_delta == -2


def test_parse_diff_empty_and_blank_lines() -> None:
    assert parse_zfs_diff(b"") == []
    assert parse_zfs_diff(b"\n\n") == []
    assert len(parse_zfs_diff(b"+\tF\t/a\n\n+\tF\t/b\r\n")) == 2


@pytest.mark.parametrize(
    "stdout",
    [
        b"X\tF\t/pool/x\n",
        b"+\tF\n",
        b"+\tF\t\n",
        b"R\tF\t/pool/a\n",
        b"R\tF\t/pool/a\t/pool/b\t/pool/c\n",
        b"M\tF\t/pool/a\tbogus\n",
        b"M\tF\t/pool/a\t(+1)\t(+2)\n",
        b"+\tF\t/pool/a\textra\n",
    ],
)
def test_parse_diff_malformed_raises(stdout: bytes) -> None:
    with pytest.raises(ZfsDiffParseError):
        parse_zfs_diff(stdout)


def test_unescape_variants() -> None:
    assert unescape_zfs_path(b"plain") == b"plain"
    assert unescape_zfs_path(b"space\\0040ohere") == b"space here"
    assert unescape_zfs_path(b"\\0011o") == b"\t"
    assert unescape_zfs_path(b"\\41") == b"!"
    assert unescape_zfs_path(b"\\x41") == b"A"
    assert unescape_zfs_path(b"\\\\") == b"\\"
    assert unescape_zfs_path(b"a\\qb") == b"a\\qb"
    assert unescape_zfs_path(b"trailing\\") == b"trailing\\"
    assert unescape_zfs_path(b"\\0040") == b" "  # tolerant: missing literal 'o'
    assert unescape_zfs_path(b"\\1010") == b"A0"  # ambiguous > 0xff => 3 digits
    assert unescape_zfs_path(b"\\0377o") == b"\xff"


def test_parse_holds() -> None:
    stdout = (
        b"tank/data@s1\tnasbackup\tFri Dec  4 17:00:00 2026\n"
        b"tank/data@s1\tother\tSat Dec  5 17:00:00 2026\n"
        b"\n"
    )
    assert parse_zfs_holds(stdout) == {
        "nasbackup": "Fri Dec  4 17:00:00 2026",
        "other": "Sat Dec  5 17:00:00 2026",
    }
    assert parse_zfs_holds(b"NAME\tTAG\tTIMESTAMP\n") == {}
    assert parse_zfs_holds(b"") == {}


# ---------------------------------------------------------------------------
# names and validation
# ---------------------------------------------------------------------------


def test_snapshot_name() -> None:
    when = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert snapshot_name("s115", "task-1", when) == "s115-task-1-20260102T030405Z"
    naive = datetime(2026, 1, 2, 3, 4, 5)
    assert snapshot_name("s115", "task-1", naive) == "s115-task-1-20260102T030405Z"
    assert snapshot_name("s115", "A", when).endswith("Z")


@pytest.mark.parametrize(
    "task_id",
    ["", "-bad", "bad id", "bad/id", "bad@id", "a" * 65, "a\n"],
)
def test_snapshot_name_rejects_bad_task_id(task_id: str) -> None:
    with pytest.raises(ValidationError):
        snapshot_name("s115", task_id)


def test_validate_snapshot_component() -> None:
    assert validate_snapshot_component("s115-task-20260102T030405Z")
    for bad in ["", "-x", "a/b", "a@b", "a#b", "a b", "a\tb", ".", "..", "a\x00b"]:
        with pytest.raises(ValidationError):
            validate_snapshot_component(bad)
    with pytest.raises(ValidationError):
        validate_snapshot_component("a" * 256)


def test_validate_dataset() -> None:
    assert validate_dataset("tank/data-set_1.v2:enc")
    for bad in ["", "-tank", "tank data", "tank@x", "/tank", "tank/", "tank//x", "tank/../x", "tank\x00"]:
        with pytest.raises(ValidationError):
            validate_dataset(bad)


def test_validate_hold_tag() -> None:
    assert validate_hold_tag("nasbackup")
    for bad in ["", "-x", "a b", "a\tb", "a\x00b"]:
        with pytest.raises(ValidationError):
            validate_hold_tag(bad)


# ---------------------------------------------------------------------------
# properties
# ---------------------------------------------------------------------------


def test_dataset_guid_and_argv_exactness() -> None:
    runner = FakeRunner().expect(
        "get", "-H", "-o", "value", "guid", DATASET, stdout=b"123456789\n"
    )
    adapter = make_adapter(runner)
    assert adapter.dataset_guid() == "123456789"
    assert runner.calls == [
        ((BINARY, "get", "-H", "-o", "value", "guid", DATASET), 60.0)
    ]


def test_get_property_accepts_snapshot_names() -> None:
    runner = FakeRunner().expect(
        "get",
        "-H",
        "-o",
        "value",
        "mountpoint",
        "tank/data@s1",
        stdout=b"/mnt/tank/data\n",
    )
    assert make_adapter(runner).get_property("tank/data@s1", "mountpoint") == MOUNT


def test_invalid_property_or_name_never_runs_a_command() -> None:
    runner = FakeRunner()
    adapter = make_adapter(runner)
    with pytest.raises(ValidationError):
        adapter.get_property(DATASET, "-o")
    with pytest.raises(ValidationError):
        adapter.get_property("tank/../data", "guid")
    with pytest.raises(ValidationError):
        adapter.get_property("tank/data@bad/name", "guid")
    assert runner.calls == []


# ---------------------------------------------------------------------------
# environment
# ---------------------------------------------------------------------------


def _environment_responses(
    runner: FakeRunner,
    mountpoint: Path,
    *,
    snapdir: str = "hidden",
    version_rc: int = 0,
    guid_rc: int = 0,
) -> None:
    runner.expect(
        "version",
        stdout=b"zfs-2.3.9-0\nzfs-kmod-2.3.9-0\n",
        stderr=b"" if version_rc == 0 else b"nope\n",
        returncode=version_rc,
    )
    runner.expect(
        "get",
        "-H",
        "-o",
        "value",
        "guid",
        DATASET,
        stdout=b"555\n" if guid_rc == 0 else b"",
        stderr=b"" if guid_rc == 0 else b"cannot open dataset\n",
        returncode=guid_rc,
    )
    runner.expect(
        "get",
        "-H",
        "-o",
        "value",
        "mountpoint",
        DATASET,
        stdout=str(mountpoint).encode() + b"\n",
    )
    runner.expect(
        "get",
        "-H",
        "-o",
        "value",
        "snapdir",
        DATASET,
        stdout=snapdir.encode() + b"\n",
    )


def test_check_environment_ok(tmp_path: Path) -> None:
    mountpoint = tmp_path / "mnt"
    (mountpoint / ".zfs" / "snapshot").mkdir(parents=True)
    device = tmp_path / "zfs-device"
    device.write_bytes(b"")
    runner = FakeRunner()
    _environment_responses(runner, mountpoint)
    env = make_adapter(runner, device_path=device).check_environment()
    assert env.ok is True
    assert env.problems == ()
    assert env.zfs_version == "zfs-2.3.9-0"
    assert env.device_present is True
    assert env.dataset_guid == "555"
    assert env.mountpoint == str(mountpoint)
    assert env.snapdir == "hidden"
    assert env.snapshot_dir_readable is True
    assert runner.suffixes()[0] == ("version",)
    assert (
        "get",
        "-H",
        "-o",
        "value",
        "guid",
        DATASET,
    ) in runner.suffixes()


def test_check_environment_reports_all_problems(tmp_path: Path) -> None:
    mountpoint = tmp_path / "mnt"
    mountpoint.mkdir()
    runner = FakeRunner()
    _environment_responses(
        runner, mountpoint, version_rc=1, guid_rc=1
    )
    env = make_adapter(runner, device_path=tmp_path / "missing-device").check_environment()
    assert env.ok is False
    assert env.device_present is False
    assert env.zfs_version == ""
    assert env.dataset_guid is None
    assert env.snapshot_dir_readable is False
    joined = "\n".join(env.problems)
    assert "missing" in joined
    assert "version failed" in joined
    assert "GUID" in joined
    assert "snapshot directory" in joined


def test_check_environment_snapdir_disabled(tmp_path: Path) -> None:
    mountpoint = tmp_path / "mnt"
    (mountpoint / ".zfs" / "snapshot").mkdir(parents=True)
    runner = FakeRunner()
    _environment_responses(runner, mountpoint, snapdir="disabled")
    env = make_adapter(runner, device_path=tmp_path).check_environment()
    assert env.ok is False
    assert any("snapdir=disabled" in problem for problem in env.problems)


def test_check_environment_snapdir_not_required(tmp_path: Path) -> None:
    mountpoint = tmp_path / "mnt"
    (mountpoint / ".zfs" / "snapshot").mkdir(parents=True)
    runner = FakeRunner()
    _environment_responses(runner, mountpoint, snapdir="disabled")
    env = make_adapter(runner, device_path=tmp_path).check_environment(
        require_snapshot_dir=False
    )
    assert env.ok is True


def test_check_environment_without_dataset(tmp_path: Path) -> None:
    runner = FakeRunner().expect("version", stdout=b"zfs-2.3.9-0\n")
    env = make_adapter(runner, dataset="", device_path=tmp_path).check_environment()
    assert env.ok is False
    assert "no ZFS dataset" in "\n".join(env.problems)
    assert env.dataset_guid is None


class RaisingRunner:
    """Runner that fails to execute every command."""

    def run(self, argv, *, timeout: float | None = None) -> CommandResult:  # type: ignore[override]
        raise ZfsCommandError(
            "cannot execute zfs", argv=argv, returncode=None, stderr=b"ENOENT"
        )


def test_check_environment_survives_runner_exceptions(tmp_path: Path) -> None:
    env = ZfsAdapter(
        ZfsSettings(dataset=DATASET),
        RaisingRunner(),
        device_path=tmp_path / "missing-device",
    ).check_environment()
    assert env.ok is False
    joined = "\n".join(env.problems)
    assert "cannot run" in joined
    assert "GUID" in joined
    assert "mountpoint" in joined
    assert "snapdir" in joined


def test_check_environment_invalid_dataset_is_reported(tmp_path: Path) -> None:
    runner = FakeRunner().expect("version", stdout=b"zfs-2.3.9-0\n")
    env = make_adapter(
        runner, dataset="bad dataset", device_path=tmp_path
    ).check_environment()
    assert env.ok is False
    assert any("invalid dataset" in problem for problem in env.problems)
    assert runner.suffixes() == [("version",)]


# ---------------------------------------------------------------------------
# snapshot lifecycle
# ---------------------------------------------------------------------------


def test_create_snapshot_exact_commands() -> None:
    runner = (
        FakeRunner()
        .expect("snapshot", "tank/data@s1")
        .expect(
            "get",
            "-H",
            "-p",
            "-o",
            "value",
            "guid",
            "tank/data@s1",
            stdout=b"987\n",
        )
        .expect(
            "get",
            "-H",
            "-p",
            "-o",
            "value",
            "creation",
            "tank/data@s1",
            stdout=b"1700000000\n",
        )
    )
    info = make_adapter(runner).create_snapshot("s1")
    assert info == SnapshotInfo(
        dataset=DATASET,
        name="s1",
        full_name="tank/data@s1",
        guid="987",
        creation_ns=1_700_000_000_000_000_000,
        holds=(),
    )
    assert runner.suffixes() == [
        ("snapshot", "tank/data@s1"),
        ("get", "-H", "-p", "-o", "value", "guid", "tank/data@s1"),
        ("get", "-H", "-p", "-o", "value", "creation", "tank/data@s1"),
    ]


def test_create_snapshot_rejects_bad_names() -> None:
    runner = FakeRunner()
    adapter = make_adapter(runner)
    for bad in ["-r", "a/b", "a@b", "a b", ""]:
        with pytest.raises(ValidationError):
            adapter.create_snapshot(bad)
    assert runner.calls == []


def test_get_snapshot_and_holds() -> None:
    runner = (
        FakeRunner()
        .expect(
            "list",
            "-H",
            "-p",
            "-o",
            "name,guid,creation",
            "-t",
            "snapshot",
            "tank/data@s1",
            stdout=snapshot_line("tank/data@s1"),
        )
        .expect(
            "holds",
            "-H",
            "tank/data@s1",
            stdout=b"tank/data@s1\tnasbackup\tFri Dec  4 17:00:00 2026\n",
        )
    )
    info = make_adapter(runner).get_snapshot("s1")
    assert info is not None
    assert info.holds == ("nasbackup",)
    assert info.creation_ns == 1_700_000_000_000_000_000
    assert runner.suffixes() == [
        (
            "list",
            "-H",
            "-p",
            "-o",
            "name,guid,creation",
            "-t",
            "snapshot",
            "tank/data@s1",
        ),
        ("holds", "-H", "tank/data@s1"),
    ]


def test_get_snapshot_absent_returns_none() -> None:
    runner = FakeRunner().expect(
        "list",
        "-H",
        "-p",
        "-o",
        "name,guid,creation",
        "-t",
        "snapshot",
        "tank/data@s1",
        returncode=1,
        stderr=b"dataset does not exist\n",
    )
    assert make_adapter(runner).get_snapshot("s1") is None


def test_get_snapshot_refuses_foreign_dataset() -> None:
    runner = FakeRunner()
    with pytest.raises(ZfsError):
        make_adapter(runner).get_snapshot("other/data@s1")
    assert runner.calls == []


def test_list_snapshots_accepts_full_name_prefix() -> None:
    runner = (
        FakeRunner()
        .expect(
            "list",
            "-H",
            "-p",
            "-o",
            "name,guid,creation",
            "-t",
            "snapshot",
            "-d",
            "1",
            DATASET,
            stdout=snapshot_line("tank/data@abc", "1", 10)
            + snapshot_line("tank/data@def", "2", 20),
        )
        .expect("holds", "-H", "tank/data@abc", stdout=b"")
        .expect("holds", "-H", "tank/data@def", stdout=b"")
    )
    snapshots = make_adapter(runner).list_snapshots("tank/data@ab")
    assert [snapshot.name for snapshot in snapshots] == ["abc"]


def test_list_snapshots_filters_prefix() -> None:
    runner = (
        FakeRunner()
        .expect(
            "list",
            "-H",
            "-p",
            "-o",
            "name,guid,creation",
            "-t",
            "snapshot",
            "-d",
            "1",
            DATASET,
            stdout=(
                snapshot_line("tank/data@s115-a-20260101T000000Z", "1", 10)
                + snapshot_line("tank/data@s115-b-20260102T000000Z", "2", 20)
                + snapshot_line("tank/data@other", "3", 30)
            ),
        )
        .expect(
            "holds",
            "-H",
            "tank/data@s115-a-20260101T000000Z",
            stdout=b"tank/data@s115-a-20260101T000000Z\tnasbackup\tX\n",
        )
        .expect(
            "holds",
            "-H",
            "tank/data@s115-b-20260102T000000Z",
            stdout=b"",
        )
        .expect("holds", "-H", "tank/data@other", stdout=b"")
    )
    snapshots = make_adapter(runner).list_snapshots("s115-")
    assert [snapshot.name for snapshot in snapshots] == [
        "s115-a-20260101T000000Z",
        "s115-b-20260102T000000Z",
    ]
    assert snapshots[0].holds == ("nasbackup",)
    assert snapshots[1].holds == ()


def test_ensure_hold_idempotent_when_present() -> None:
    runner = FakeRunner().expect(
        "holds",
        "-H",
        "tank/data@s1",
        stdout=b"tank/data@s1\tnasbackup\tX\n",
    )
    make_adapter(runner).ensure_hold("s1")
    assert runner.suffixes() == [("holds", "-H", "tank/data@s1")]


def test_hold_then_verify() -> None:
    runner = (
        FakeRunner()
        .expect("hold", "nasbackup", "tank/data@s1")
        .expect(
            "holds",
            "-H",
            "tank/data@s1",
            stdout=b"tank/data@s1\tnasbackup\tX\n",
        )
    )
    make_adapter(runner).hold("s1")
    assert runner.suffixes() == [
        ("hold", "nasbackup", "tank/data@s1"),
        ("holds", "-H", "tank/data@s1"),
    ]


def test_hold_failure_raises_zfs_hold_error() -> None:
    runner = (
        FakeRunner()
        .expect("holds", "-H", "tank/data@s1", stdout=b"")
        .expect(
            "hold",
            "nasbackup",
            "tank/data@s1",
            returncode=1,
            stderr=b"permission denied\n",
        )
    )
    with pytest.raises(ZfsHoldError) as excinfo:
        make_adapter(runner).hold("s1")
    assert excinfo.value.details["returncode"] == 1
    assert "permission denied" in excinfo.value.details["stderr"]


def test_create_and_hold_cleans_up_when_hold_fails() -> None:
    runner = (
        FakeRunner()
        .expect("snapshot", "tank/data@s1")
        .expect(
            "get",
            "-H",
            "-p",
            "-o",
            "value",
            "guid",
            "tank/data@s1",
            stdout=b"987\n",
        )
        .expect(
            "get",
            "-H",
            "-p",
            "-o",
            "value",
            "creation",
            "tank/data@s1",
            stdout=b"1700000000\n",
        )
        .expect("holds", "-H", "tank/data@s1", stdout=b"")
        .expect(
            "hold",
            "nasbackup",
            "tank/data@s1",
            returncode=1,
            stderr=b"device unavailable\n",
        )
        .expect("destroy", "tank/data@s1")
    )
    with pytest.raises(ZfsHoldError):
        make_adapter(runner).create_and_hold("s1")
    assert ("destroy", "tank/data@s1") in runner.suffixes()
    assert "-r" not in {arg for call in runner.suffixes() for arg in call}


def test_create_and_hold_success() -> None:
    runner = (
        FakeRunner()
        .expect("snapshot", "tank/data@s1")
        .expect(
            "get", "-H", "-p", "-o", "value", "guid", "tank/data@s1", stdout=b"987\n"
        )
        .expect(
            "get",
            "-H",
            "-p",
            "-o",
            "value",
            "creation",
            "tank/data@s1",
            stdout=b"1700000000\n",
        )
        .expect("holds", "-H", "tank/data@s1", stdout=b"")
        .expect("hold", "nasbackup", "tank/data@s1")
        .expect(
            "holds",
            "-H",
            "tank/data@s1",
            stdout=b"tank/data@s1\tnasbackup\tX\n",
        )
    )
    info = make_adapter(runner).create_and_hold("s1")
    assert info.holds == ("nasbackup",)
    assert "snapshot" in {call[0] for call in runner.suffixes()}


# ---------------------------------------------------------------------------
# release / destroy
# ---------------------------------------------------------------------------


def test_release_refuses_foreign_tag_without_opt_in() -> None:
    runner = FakeRunner()
    with pytest.raises(ZfsError):
        make_adapter(runner).release("s1", "other")
    assert runner.calls == []


def test_release_foreign_allowed() -> None:
    runner = (
        FakeRunner()
        .expect(
            "holds",
            "-H",
            "tank/data@s1",
            stdout=(
                b"tank/data@s1\tnasbackup\tX\n"
                b"tank/data@s1\tother\tY\n"
            ),
        )
        .expect("release", "other", "tank/data@s1")
        .expect(
            "holds",
            "-H",
            "tank/data@s1",
            stdout=b"tank/data@s1\tnasbackup\tX\n",
        )
    )
    make_adapter(runner).release("s1", "other", allow_foreign=True)
    assert ("release", "other", "tank/data@s1") in runner.suffixes()


def test_release_is_idempotent_when_absent() -> None:
    runner = FakeRunner().expect("holds", "-H", "tank/data@s1", stdout=b"")
    make_adapter(runner).release("s1")
    assert runner.suffixes() == [("holds", "-H", "tank/data@s1")]


def _destroy_responses(
    runner: FakeRunner,
    *,
    holds: bytes,
    destroy_rc: int = 0,
    after_absent: bool = True,
) -> None:
    list_args = (
        "list",
        "-H",
        "-p",
        "-o",
        "name,guid,creation",
        "-t",
        "snapshot",
        "tank/data@s1",
    )
    if after_absent:
        runner.expect(
            *list_args, stdout=snapshot_line("tank/data@s1")
        ).expect(*list_args, returncode=1)
    else:
        runner.expect(*list_args, stdout=snapshot_line("tank/data@s1"))
    runner.expect("holds", "-H", "tank/data@s1", stdout=holds)
    runner.expect(
        "destroy",
        "tank/data@s1",
        stdout=b"",
        stderr=b"" if destroy_rc == 0 else b"busy\n",
        returncode=destroy_rc,
    )


def test_destroy_refuses_own_hold() -> None:
    runner = FakeRunner().expect(
        "list",
        "-H",
        "-p",
        "-o",
        "name,guid,creation",
        "-t",
        "snapshot",
        "tank/data@s1",
        stdout=snapshot_line("tank/data@s1"),
    ).expect(
        "holds",
        "-H",
        "tank/data@s1",
        stdout=b"tank/data@s1\tnasbackup\tX\n",
    )
    with pytest.raises(ZfsError) as excinfo:
        make_adapter(runner).destroy_snapshot("s1")
    assert "release" in excinfo.value.message
    assert "destroy" not in {call[0] for call in runner.suffixes()}


def test_destroy_refuses_foreign_hold() -> None:
    runner = FakeRunner().expect(
        "list",
        "-H",
        "-p",
        "-o",
        "name,guid,creation",
        "-t",
        "snapshot",
        "tank/data@s1",
        stdout=snapshot_line("tank/data@s1"),
    ).expect(
        "holds",
        "-H",
        "tank/data@s1",
        stdout=b"tank/data@s1\tother\tX\n",
    )
    with pytest.raises(ZfsError) as excinfo:
        make_adapter(runner).destroy_snapshot("s1", require_ours=False)
    assert "holds" in excinfo.value.message
    assert "destroy" not in {call[0] for call in runner.suffixes()}


def test_destroy_single_non_recursive_snapshot() -> None:
    runner = FakeRunner()
    _destroy_responses(runner, holds=b"")
    make_adapter(runner).destroy_snapshot("s1")
    assert ("destroy", "tank/data@s1") in runner.suffixes()
    for call in runner.suffixes():
        assert "-r" not in call
        assert "-R" not in call


def test_destroy_absent_is_idempotent() -> None:
    runner = FakeRunner().expect(
        "list",
        "-H",
        "-p",
        "-o",
        "name,guid,creation",
        "-t",
        "snapshot",
        "tank/data@s1",
        returncode=1,
    )
    make_adapter(runner).destroy_snapshot("s1")
    assert "destroy" not in {call[0] for call in runner.suffixes()}


def test_destroy_guid_mismatch() -> None:
    runner = FakeRunner().expect(
        "list",
        "-H",
        "-p",
        "-o",
        "name,guid,creation",
        "-t",
        "snapshot",
        "tank/data@s1",
        stdout=snapshot_line("tank/data@s1", guid="111"),
    ).expect("holds", "-H", "tank/data@s1", stdout=b"")
    with pytest.raises(ZfsError) as excinfo:
        make_adapter(runner).destroy_snapshot("s1", expected_guid="222")
    assert "GUID mismatch" in excinfo.value.message
    assert "destroy" not in {call[0] for call in runner.suffixes()}


def test_destroy_reports_survivor() -> None:
    runner = FakeRunner()
    _destroy_responses(runner, holds=b"", after_absent=False)
    with pytest.raises(ZfsError) as excinfo:
        make_adapter(runner).destroy_snapshot("s1")
    assert "still exists" in excinfo.value.message


def test_destroy_command_failure() -> None:
    runner = FakeRunner()
    _destroy_responses(runner, holds=b"", destroy_rc=1)
    with pytest.raises(ZfsError):
        make_adapter(runner).destroy_snapshot("s1")


def test_cleanup_releases_then_destroys() -> None:
    runner = (
        FakeRunner()
        .expect(
            "list",
            "-H",
            "-p",
            "-o",
            "name,guid,creation",
            "-t",
            "snapshot",
            "tank/data@s1",
            stdout=snapshot_line("tank/data@s1"),
        )
        .expect(
            "holds",
            "-H",
            "tank/data@s1",
            stdout=b"tank/data@s1\tnasbackup\tX\n",
        )
        .expect(
            "holds",
            "-H",
            "tank/data@s1",
            stdout=b"tank/data@s1\tnasbackup\tX\n",
        )
        .expect("release", "nasbackup", "tank/data@s1")
        .expect("holds", "-H", "tank/data@s1", stdout=b"")
        .expect(
            "list",
            "-H",
            "-p",
            "-o",
            "name,guid,creation",
            "-t",
            "snapshot",
            "tank/data@s1",
            stdout=snapshot_line("tank/data@s1"),
        )
        .expect("holds", "-H", "tank/data@s1", stdout=b"")
        .expect("destroy", "tank/data@s1")
        .expect(
            "list",
            "-H",
            "-p",
            "-o",
            "name,guid,creation",
            "-t",
            "snapshot",
            "tank/data@s1",
            returncode=1,
        )
    )
    make_adapter(runner).cleanup_snapshot("s1")
    suffixes = runner.suffixes()
    assert ("release", "nasbackup", "tank/data@s1") in suffixes
    assert ("destroy", "tank/data@s1") in suffixes


# ---------------------------------------------------------------------------
# diff
# ---------------------------------------------------------------------------


def test_diff_mapping() -> None:
    stdout = (
        b"+\tF\t/mnt/tank/data/new\n"
        b"-\tF\t/mnt/tank/data/old\n"
        b"M\tF\t/mnt/tank/data/mod\t(+1)\n"
        b"R\tF\t/mnt/tank/data/a\t/mnt/tank/data/b\n"
    )
    runner = FakeRunner().expect(
        "diff", "-FH", "tank/data@old", "tank/data@new", stdout=stdout
    )
    entries = make_adapter(runner).diff("old", "new")
    assert [entry.kind for entry in entries] == [
        ZfsDiffType.ADDED,
        ZfsDiffType.REMOVED,
        ZfsDiffType.MODIFIED,
        ZfsDiffType.RENAMED,
    ]
    assert entries[2].link_delta == 1
    assert runner.calls == [
        ((BINARY, "diff", "-FH", "tank/data@old", "tank/data@new"), 60.0)
    ]


def test_diff_command_failure() -> None:
    runner = FakeRunner().expect(
        "diff",
        "-FH",
        "tank/data@old",
        "tank/data@new",
        returncode=1,
        stderr=b"permission denied\n",
    )
    with pytest.raises(ZfsCommandError) as excinfo:
        make_adapter(runner).diff("old", "new")
    assert excinfo.value.returncode == 1
    assert excinfo.value.argv == (
        BINARY,
        "diff",
        "-FH",
        "tank/data@old",
        "tank/data@new",
    )
    assert b"permission denied" in excinfo.value.stderr


def test_diff_requires_same_dataset() -> None:
    runner = FakeRunner()
    with pytest.raises(ZfsError):
        make_adapter(runner).diff("old", "other/data@new")
    assert runner.calls == []


def test_relative_path_mountpoint_boundaries() -> None:
    runner = FakeRunner().expect(
        "get", "-H", "-o", "value", "mountpoint", DATASET, stdout=MOUNT.encode() + b"\n"
    )
    adapter = make_adapter(runner)
    assert adapter.relative_path(MOUNT.encode() + b"/a/b") == b"a/b"
    assert adapter.relative_path(MOUNT.encode()) == b""
    assert adapter.relative_path(MOUNT.encode() + b"ish/x") == MOUNT.encode() + b"ish/x"
    assert adapter.relative_path(b"/other/x") == b"/other/x"


# ---------------------------------------------------------------------------
# mount paths
# ---------------------------------------------------------------------------


def _mount_adapter(tmp_path: Path, runner: FakeRunner, *, snapdir: str = "hidden"):
    runner.expect(
        "get", "-H", "-o", "value", "mountpoint", DATASET, stdout=str(tmp_path).encode() + b"\n"
    ).expect(
        "get", "-H", "-o", "value", "snapdir", DATASET, stdout=snapdir.encode() + b"\n"
    )
    return make_adapter(runner)


def test_snapshot_mount_path_and_subdirs(tmp_path: Path) -> None:
    snapshot_root = tmp_path / ".zfs" / "snapshot" / "s1"
    (snapshot_root / "dir").mkdir(parents=True)
    (snapshot_root / "dir" / "file.txt").write_bytes(b"hello")
    adapter = _mount_adapter(tmp_path, FakeRunner())
    assert adapter.snapshot_mount_path("s1") == snapshot_root
    assert adapter.snapshot_mount_path("s1", subdir=b"dir/file.txt").read_bytes() == b"hello"
    assert adapter.snapshot_mount_path("s1", subdir="dir") == snapshot_root / "dir"
    assert adapter.verify_snapshot_readable("s1") is True


@pytest.mark.parametrize("subdir", [b"../escape", b"/absolute", b"dir//file", b".", b"dir/./x", b"a\x00b"])
def test_snapshot_mount_path_rejects_bad_subdir(tmp_path: Path, subdir: bytes) -> None:
    snapshot_root = tmp_path / ".zfs" / "snapshot" / "s1"
    (snapshot_root / "dir").mkdir(parents=True)
    adapter = _mount_adapter(tmp_path, FakeRunner())
    with pytest.raises(ZfsPathError):
        adapter.snapshot_mount_path("s1", subdir=subdir)


def test_snapshot_mount_path_rejects_symlink_escape(tmp_path: Path) -> None:
    snapshot_root = tmp_path / ".zfs" / "snapshot" / "s1"
    snapshot_root.mkdir(parents=True)
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret").write_bytes(b"nope")
    (snapshot_root / "link").symlink_to(outside)
    adapter = _mount_adapter(tmp_path, FakeRunner())
    with pytest.raises(ZfsPathError):
        adapter.snapshot_mount_path("s1", subdir=b"link/secret")


def test_snapshot_root_symlink_escape_rejected(tmp_path: Path) -> None:
    parent = tmp_path / ".zfs" / "snapshot"
    parent.mkdir(parents=True)
    outside = tmp_path / "outside"
    outside.mkdir()
    (parent / "s1").symlink_to(outside)
    adapter = _mount_adapter(tmp_path, FakeRunner())
    with pytest.raises(ZfsPathError):
        adapter.snapshot_mount_path("s1")


def test_snapshot_mount_path_missing(tmp_path: Path) -> None:
    adapter = _mount_adapter(tmp_path, FakeRunner())
    with pytest.raises(ZfsPathError):
        adapter.snapshot_mount_path("missing")
    assert adapter.verify_snapshot_readable("missing") is False


def test_snapshot_mount_path_snapdir_disabled(tmp_path: Path) -> None:
    adapter = _mount_adapter(tmp_path, FakeRunner(), snapdir="disabled")
    with pytest.raises(ZfsEnvironmentError) as excinfo:
        adapter.snapshot_mount_path("s1")
    assert "snapdir=disabled" in excinfo.value.message
    assert "hidden" in excinfo.value.message


def test_mount_root_override(tmp_path: Path) -> None:
    root = tmp_path / "mapped"
    (root / ".zfs" / "snapshot" / "s1").mkdir(parents=True)
    runner = FakeRunner().expect(
        "get", "-H", "-o", "value", "snapdir", DATASET, stdout=b"hidden\n"
    )
    adapter = make_adapter(runner, mount_root=root)
    assert adapter.snapshot_mount_path("s1") == root / ".zfs" / "snapshot" / "s1"
    assert adapter.relative_path(b"whatever") == b"whatever"
    assert runner.suffixes() == [("get", "-H", "-o", "value", "snapdir", DATASET)]


# ---------------------------------------------------------------------------
# misc
# ---------------------------------------------------------------------------


def test_version_info(tmp_path: Path) -> None:
    runner = FakeRunner().expect(
        "version", stdout=b"zfs-2.3.9-0\nzfs-kmod-2.3.9-0\n"
    )
    info = make_adapter(runner, device_path=tmp_path).version_info()
    assert info["version"] == "zfs-2.3.9-0"
    assert info["device_present"] is True
    assert info["returncode"] == 0


def test_version_info_reports_failure(tmp_path: Path) -> None:
    runner = FakeRunner().expect(
        "version", returncode=1, stderr=b"not found\n"
    )
    info = make_adapter(runner, device_path=tmp_path).version_info()
    assert info["version"] == ""
    assert info["returncode"] == 1


def test_subprocess_runner_raw_bytes() -> None:
    runner = SubprocessRunner()
    result = runner.run([sys.executable, "-c", "import sys; sys.stdout.buffer.write(b'hi')"])
    assert result.returncode == 0
    assert result.stdout == b"hi"
    failed = runner.run([sys.executable, "-c", "raise SystemExit(3)"])
    assert failed.returncode == 3


def test_subprocess_runner_timeout() -> None:
    runner = SubprocessRunner()
    with pytest.raises(ZfsCommandError) as excinfo:
        runner.run(
            [sys.executable, "-c", "import time; time.sleep(5)"], timeout=0.05
        )
    assert excinfo.value.returncode is None


def test_subprocess_runner_missing_binary() -> None:
    with pytest.raises(ZfsCommandError):
        SubprocessRunner().run(["/definitely/not/a/binary"])


def test_snapshot_info_accepts_full_name() -> None:
    runner = (
        FakeRunner()
        .expect(
            "holds",
            "-H",
            "tank/data@s1",
            stdout=b"tank/data@s1\tnasbackup\tX\n",
        )
        .expect("snapshot", "tank/data@s2")
        .expect("get", "-H", "-p", "-o", "value", "guid", "tank/data@s2", stdout=b"1\n")
        .expect(
            "get", "-H", "-p", "-o", "value", "creation", "tank/data@s2", stdout=b"2\n"
        )
    )
    adapter = make_adapter(runner)
    info = SnapshotInfo(DATASET, "s1", "tank/data@s1", "5", 1)
    adapter.ensure_hold(info)
    assert runner.suffixes() == [("holds", "-H", "tank/data@s1")]
    adapter.create_snapshot("s2")


def test_adaptive_snapshot_access_prefers_nfs_then_ssh_then_local(tmp_path: Path) -> None:
    local = tmp_path / "local"
    nfs = tmp_path / "nfs"
    ssh = tmp_path / "ssh"
    for root, marker in ((local, b"local"), (nfs, b"nfs"), (ssh, b"ssh")):
        snap = root / ".zfs" / "snapshot" / "s1"
        snap.mkdir(parents=True)
        (snap / "file.txt").write_bytes(marker)
    runner = FakeRunner().expect(
        "get", "-H", "-o", "value", "snapdir", DATASET, stdout=b"hidden\n"
    )
    adapter = make_adapter(
        runner,
        mount_root=local,
        snapshot_access="auto",
        nfs_mount_root=nfs,
        ssh_mount_root=ssh,
    )
    assert adapter.snapshot_mount_path("s1", subdir=b"file.txt").read_bytes() == b"nfs"

    shutil.rmtree(nfs)
    runner = FakeRunner().expect(
        "get", "-H", "-o", "value", "snapdir", DATASET, stdout=b"hidden\n"
    )
    adapter = make_adapter(
        runner,
        mount_root=local,
        snapshot_access="auto",
        nfs_mount_root=nfs,
        ssh_mount_root=ssh,
    )
    assert adapter.snapshot_mount_path("s1", subdir=b"file.txt").read_bytes() == b"ssh"

    shutil.rmtree(ssh)
    runner = FakeRunner().expect(
        "get", "-H", "-o", "value", "snapdir", DATASET, stdout=b"hidden\n"
    )
    adapter = make_adapter(
        runner,
        mount_root=local,
        snapshot_access="auto",
        nfs_mount_root=nfs,
        ssh_mount_root=ssh,
    )
    assert adapter.snapshot_mount_path("s1", subdir=b"file.txt").read_bytes() == b"local"


def test_explicit_snapshot_access_requires_configured_mount(tmp_path: Path) -> None:
    runner = FakeRunner().expect(
        "get", "-H", "-o", "value", "snapdir", DATASET, stdout=b"hidden\n"
    )
    adapter = make_adapter(runner, snapshot_access="nfs")
    with pytest.raises(ZfsEnvironmentError, match="nfs_mount_root"):
        adapter.snapshot_mount_path("s1")


def test_explicit_ssh_snapshot_access_uses_ssh_mount(tmp_path: Path) -> None:
    ssh = tmp_path / "ssh"
    snap = ssh / ".zfs" / "snapshot" / "s1"
    snap.mkdir(parents=True)
    (snap / "file.txt").write_bytes(b"ssh")
    runner = FakeRunner().expect(
        "get", "-H", "-o", "value", "snapdir", DATASET, stdout=b"hidden\n"
    )
    adapter = make_adapter(
        runner,
        mount_root=tmp_path / "local",
        snapshot_access="ssh",
        ssh_mount_root=ssh,
        nfs_mount_root=tmp_path / "nfs",
    )
    assert adapter.snapshot_mount_path("s1", subdir=b"file.txt").read_bytes() == b"ssh"

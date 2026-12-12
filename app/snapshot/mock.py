"""In-memory ZFS CLI backend for tests, the web demo and local development.

``MockZfsRunner`` implements the same ``zfs`` subcommands that
:class:`app.snapshot.zfs.ZfsAdapter` uses, keeps datasets/snapshots/holds in
memory, and materialises real ``.zfs/snapshot/<name>`` trees under the dataset
mountpoint so mount-path and readability code paths are exercised for real.
Pass it as ``ZfsAdapter(settings, runner)``; no ZFS tooling or ``/dev/zfs`` is
touched.
"""

from __future__ import annotations

import os
import shutil
import tempfile
import time
from collections.abc import Mapping, Sequence
from pathlib import Path

from app.snapshot.zfs_command import CommandResult

_COMMANDS = {
    "version",
    "--version",
    "get",
    "list",
    "snapshot",
    "holds",
    "hold",
    "release",
    "destroy",
    "diff",
}
_VALUE_OPTIONS = {"-o", "-t", "-d", "-s", "-S"}
_FLAG_OPTIONS = {"-H", "-p", "-F", "-h"}
_SNAPDIR_VALUES = {"hidden", "visible", "disabled"}


def escape_zfs_path(raw: bytes) -> bytes:
    """Inverse of :func:`app.snapshot.zfs.unescape_zfs_path` (libzfs format)."""
    out = bytearray()
    for byte in raw:
        if 0x20 < byte < 0x7F and byte != 0x5C:
            out.append(byte)
        else:
            out.extend(f"\\{byte:04o}o".encode("ascii"))
    return bytes(out)


def _normalise_tree(mapping: Mapping[bytes, bytes]) -> dict[bytes, bytes]:
    tree: dict[bytes, bytes] = {}
    for raw_path, content in mapping.items():
        if not isinstance(raw_path, bytes) or not raw_path:
            raise ValueError("tree paths must be non-empty bytes")
        if b"\x00" in raw_path or raw_path.startswith(b"/"):
            raise ValueError(f"invalid tree path: {raw_path!r}")
        components = raw_path.split(b"/")
        if any(part in {b"", b".", b".."} for part in components):
            raise ValueError(f"invalid tree path components: {raw_path!r}")
        if not isinstance(content, (bytes, bytearray, memoryview)):
            raise ValueError("tree content must be bytes")
        tree[raw_path] = bytes(content)
    return tree


class MockZfsRunner:
    """In-memory implementation of the ZFS CLI subset used by the adapter."""

    def __init__(self) -> None:
        self._datasets: dict[str, dict[str, object]] = {}
        self._snapshots: dict[str, dict[str, object]] = {}
        self._live: dict[str, dict[bytes, bytes]] = {}
        self._diff_overrides: dict[tuple[str, str, str], bytes] = {}
        self._guid_counter = 1000
        self._temp_dirs: list[Path] = []

    # -- fixtures ---------------------------------------------------------

    def set_dataset(
        self,
        name: str,
        *,
        mountpoint: str | Path | None = None,
        guid: str | None = None,
        snapdir: str = "hidden",
    ) -> None:
        """Register/update a dataset and create its real snapshot directory."""
        if not name:
            raise ValueError("dataset name must not be empty")
        if snapdir not in _SNAPDIR_VALUES:
            raise ValueError(f"invalid snapdir: {snapdir!r}")
        existing = self._datasets.get(name)
        if mountpoint is None:
            if existing is not None:
                mountpoint = str(existing["mountpoint"])
            else:
                created = Path(tempfile.mkdtemp(prefix="s115-mock-zfs-"))
                self._temp_dirs.append(created)
                mountpoint = created
        root = Path(mountpoint)
        root.mkdir(parents=True, exist_ok=True)
        self._datasets[name] = {
            "guid": str(guid)
            if guid is not None
            else str(existing["guid"] if existing else self._next_guid()),
            "mountpoint": str(root),
            "snapdir": snapdir,
        }
        self._live.setdefault(name, {})
        if snapdir != "disabled":
            (root / ".zfs" / "snapshot").mkdir(parents=True, exist_ok=True)

    @property
    def dataset_names(self) -> tuple[str, ...]:
        return tuple(sorted(self._datasets))

    def set_live_tree(self, dataset: str, mapping: Mapping[bytes, bytes]) -> None:
        """Replace the live file tree of a dataset (``bytes path -> content``)."""
        if dataset not in self._datasets:
            raise KeyError(f"unknown dataset: {dataset}")
        self._live[dataset] = _normalise_tree(mapping)

    def set_snapshot_tree(
        self, dataset: str, snapshot: str, mapping: Mapping[bytes, bytes]
    ) -> None:
        """Replace a captured snapshot tree (and re-materialise it on disk)."""
        full_name = self._full_name(dataset, snapshot)
        record = self._snapshots.get(full_name)
        if record is None:
            raise KeyError(f"unknown snapshot: {full_name}")
        record["tree"] = _normalise_tree(mapping)
        if record.get("mount_dir"):
            self.materialize(dataset, full_name)

    def set_diff_result(
        self,
        dataset: str,
        old_snapshot: str,
        new_snapshot: str,
        stdout: bytes,
    ) -> None:
        """Force the raw stdout returned for one diff (including malformed input)."""
        self._ensure_dataset(dataset)
        old = self._component(dataset, old_snapshot)
        new = self._component(dataset, new_snapshot)
        self._diff_overrides[(dataset, old, new)] = bytes(stdout)

    def materialize(
        self, dataset: str, snapshot: str, *, root: str | Path | None = None
    ) -> Path:
        """Write a snapshot's files under its real ``.zfs/snapshot`` directory."""
        full_name = self._full_name(dataset, snapshot)
        record = self._snapshots.get(full_name)
        if record is None:
            raise KeyError(f"unknown snapshot: {full_name}")
        if root is None:
            base = (
                Path(self._ensure_dataset(dataset)["mountpoint"])
                / ".zfs"
                / "snapshot"
                / str(record["name"])
            )
        else:
            base = Path(root)
        if base.is_symlink() or base.is_file():
            base.unlink()
        elif base.exists():
            shutil.rmtree(base)
        base.mkdir(parents=True)
        for relative, content in dict(record["tree"]).items():  # type: ignore[arg-type]
            target = base / os.fsdecode(relative)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)
        record["mount_dir"] = str(base)
        return base

    def cleanup(self) -> None:
        """Remove temporary mountpoints created by this runner."""
        for directory in self._temp_dirs:
            shutil.rmtree(directory, ignore_errors=True)
        self._temp_dirs.clear()

    # -- helpers ----------------------------------------------------------

    def _next_guid(self) -> str:
        self._guid_counter += 1
        return str(self._guid_counter)

    def _ensure_dataset(self, dataset: str) -> dict[str, object]:
        record = self._datasets.get(dataset)
        if record is None:
            raise KeyError(f"unknown dataset: {dataset}")
        return record

    @staticmethod
    def _split(full_name: str) -> tuple[str, str]:
        dataset, separator, name = full_name.partition("@")
        if not separator or not dataset or not name:
            raise ValueError(f"invalid snapshot name: {full_name!r}")
        return dataset, name

    def _component(self, dataset: str, snapshot: str) -> str:
        if "@" in snapshot:
            other, name = self._split(snapshot)
            if other != dataset:
                raise ValueError(f"snapshot {snapshot!r} is not in {dataset!r}")
            return name
        return snapshot

    def _full_name(self, dataset: str, snapshot: str) -> str:
        return f"{dataset}@{self._component(dataset, snapshot)}"

    def _result(
        self,
        argv: Sequence[str],
        returncode: int,
        stdout: bytes = b"",
        stderr: bytes = b"",
    ) -> CommandResult:
        return CommandResult(
            argv=tuple(str(arg) for arg in argv),
            returncode=returncode,
            stdout=stdout,
            stderr=stderr,
        )

    def _ok(self, argv: Sequence[str], stdout: bytes = b"") -> CommandResult:
        return self._result(argv, 0, stdout=stdout)

    def _fail(self, argv: Sequence[str], message: str) -> CommandResult:
        return self._result(argv, 1, stderr=(message.rstrip("\n") + "\n").encode())

    @staticmethod
    def _positionals(args: Sequence[str]) -> list[str]:
        result: list[str] = []
        index = 1
        while index < len(args):
            arg = args[index]
            if arg in _VALUE_OPTIONS:
                index += 2
                continue
            if arg in _FLAG_OPTIONS or arg.startswith("-"):
                index += 1
                continue
            result.append(arg)
            index += 1
        return result

    # -- CommandRunner protocol ------------------------------------------

    def run(
        self, argv: Sequence[str], *, timeout: float | None = None
    ) -> CommandResult:
        args = [str(arg) for arg in argv]
        if args and args[0] not in _COMMANDS:
            args = args[1:]
        if not args:
            return self._result(argv, 1, stderr=b"mock zfs: missing command\n")
        command = args[0]
        try:
            if command in {"version", "--version"}:
                return self._ok(argv, b"zfs-2.3.9-0\nzfs-kmod-2.3.9-0\n")
            if command == "get":
                return self._cmd_get(argv, args)
            if command == "list":
                return self._cmd_list(argv, args)
            if command == "snapshot":
                return self._cmd_snapshot(argv, args)
            if command == "holds":
                return self._cmd_holds(argv, args)
            if command == "hold":
                return self._cmd_hold(argv, args)
            if command == "release":
                return self._cmd_release(argv, args)
            if command == "destroy":
                return self._cmd_destroy(argv, args)
            if command == "diff":
                return self._cmd_diff(argv, args)
        except ValueError as exc:
            return self._fail(argv, str(exc))
        return self._fail(argv, f"mock zfs: unsupported command {command!r}")

    # -- commands ---------------------------------------------------------

    def _cmd_get(self, argv: Sequence[str], args: Sequence[str]) -> CommandResult:
        positionals = self._positionals(args)
        if len(positionals) < 2:
            return self._fail(argv, "zfs get: missing property or name")
        prop, name = positionals[-2], positionals[-1]
        if "@" in name:
            full_name = name
            record = self._snapshots.get(full_name)
            if record is None:
                return self._fail(argv, f"cannot open {name!r}: dataset does not exist")
            if prop == "guid":
                value = str(record["guid"])
            elif prop == "creation":
                value = str(int(record["creation_ns"]) // 1_000_000_000)
            elif prop == "name":
                value = full_name
            else:
                value = "-"
            return self._ok(argv, value.encode() + b"\n")
        record = self._datasets.get(name)
        if record is None:
            return self._fail(argv, f"cannot open {name!r}: dataset does not exist")
        value = (
            str(record[prop]) if prop in {"guid", "mountpoint", "snapdir"} else "-"
        )
        return self._ok(argv, value.encode() + b"\n")

    def _cmd_list(self, argv: Sequence[str], args: Sequence[str]) -> CommandResult:
        if "filesystem" in args:
            names = "".join(f"{name}\n" for name in sorted(self._datasets))
            return self._ok(argv, names.encode())
        positionals = self._positionals(args)
        if not positionals:
            return self._fail(argv, "zfs list: missing dataset")
        target = positionals[-1]
        if "@" in target:
            dataset, _ = self._split(target)
            if dataset not in self._datasets:
                return self._fail(
                    argv, f"cannot open {dataset!r}: dataset does not exist"
                )
            if target not in self._snapshots:
                return self._fail(
                    argv, f"cannot open {target!r}: dataset does not exist"
                )
            wanted = [target]
        else:
            dataset = target
            if dataset not in self._datasets:
                return self._fail(
                    argv, f"cannot open {dataset!r}: dataset does not exist"
                )
            wanted = [
                full_name
                for full_name in sorted(self._snapshots)
                if str(self._snapshots[full_name]["dataset"]) == dataset
            ]
        lines = []
        for full_name in wanted:
            record = self._snapshots[full_name]
            lines.append(
                f"{full_name}\t{record['guid']}\t"
                f"{int(record['creation_ns']) // 1_000_000_000}\n"
            )
        return self._ok(argv, "".join(lines).encode())

    def _cmd_snapshot(self, argv: Sequence[str], args: Sequence[str]) -> CommandResult:
        positionals = self._positionals(args)
        if len(positionals) != 1:
            return self._fail(argv, "zfs snapshot: expected one snapshot name")
        full_name = positionals[0]
        dataset, name = self._split(full_name)
        if dataset not in self._datasets:
            return self._fail(argv, f"cannot open {dataset!r}: dataset does not exist")
        if full_name in self._snapshots:
            return self._fail(argv, f"cannot create snapshot {full_name!r}: already exists")
        creation_ns = time.time_ns() // 1_000_000_000 * 1_000_000_000
        record: dict[str, object] = {
            "dataset": dataset,
            "name": name,
            "guid": self._next_guid(),
            "creation_ns": creation_ns,
            "holds": {},
            "tree": dict(self._live.get(dataset, {})),
            "mount_dir": None,
        }
        self._snapshots[full_name] = record
        if self._datasets[dataset]["snapdir"] != "disabled":
            self.materialize(dataset, full_name)
        return self._ok(argv)

    def _cmd_holds(self, argv: Sequence[str], args: Sequence[str]) -> CommandResult:
        positionals = self._positionals(args)
        if len(positionals) != 1:
            return self._fail(argv, "zfs holds: expected one snapshot name")
        record = self._snapshots.get(positionals[0])
        if record is None:
            return self._fail(argv, f"cannot open {positionals[0]!r}: dataset does not exist")
        holds = record["holds"]
        output = b"".join(
            f"{positionals[0]}\t{tag}\t{stamp}\n".encode()
            for tag, stamp in sorted(holds.items())  # type: ignore[union-attr]
        )
        return self._ok(argv, output)

    def _cmd_hold(self, argv: Sequence[str], args: Sequence[str]) -> CommandResult:
        positionals = self._positionals(args)
        if len(positionals) != 2:
            return self._fail(argv, "zfs hold: expected tag and snapshot")
        tag, full_name = positionals
        record = self._snapshots.get(full_name)
        if record is None:
            return self._fail(argv, f"cannot open {full_name!r}: dataset does not exist")
        holds = record["holds"]
        if tag in holds:  # type: ignore[operator]
            return self._fail(argv, f"cannot hold snapshot {full_name!r}: tag already exists")
        holds[tag] = time.strftime(  # type: ignore[index]
            "%a %b %e %H:%M:%S %Y", time.gmtime()
        )
        return self._ok(argv)

    def _cmd_release(self, argv: Sequence[str], args: Sequence[str]) -> CommandResult:
        positionals = self._positionals(args)
        if len(positionals) != 2:
            return self._fail(argv, "zfs release: expected tag and snapshot")
        tag, full_name = positionals
        record = self._snapshots.get(full_name)
        if record is None:
            return self._fail(argv, f"cannot open {full_name!r}: dataset does not exist")
        holds = record["holds"]
        if tag not in holds:  # type: ignore[operator]
            return self._fail(argv, f"cannot release {full_name!r}: no such tag {tag!r}")
        del holds[tag]  # type: ignore[index]
        return self._ok(argv)

    def _cmd_destroy(self, argv: Sequence[str], args: Sequence[str]) -> CommandResult:
        if any(arg in {"-r", "-R", "--recursive"} for arg in args[1:]):
            return self._fail(argv, "mock zfs: recursive destroy is disabled")
        positionals = self._positionals(args)
        if len(positionals) != 1:
            return self._fail(argv, "zfs destroy: expected one snapshot name")
        full_name = positionals[0]
        record = self._snapshots.get(full_name)
        if record is None:
            return self._fail(argv, f"cannot open {full_name!r}: dataset does not exist")
        if record["holds"]:
            return self._fail(argv, f"cannot destroy {full_name!r}: snapshot has holds")
        del self._snapshots[full_name]
        mount_dir = record.get("mount_dir")
        if mount_dir:
            shutil.rmtree(str(mount_dir), ignore_errors=True)
        return self._ok(argv)

    def _cmd_diff(self, argv: Sequence[str], args: Sequence[str]) -> CommandResult:
        positionals = self._positionals(args)
        if len(positionals) != 2:
            return self._fail(argv, "zfs diff: expected two snapshots")
        old_full, new_full = positionals
        old_dataset, old_name = self._split(old_full)
        new_dataset, new_name = self._split(new_full)
        if old_dataset != new_dataset:
            return self._fail(argv, "zfs diff: snapshots must be in the same dataset")
        old_record = self._snapshots.get(old_full)
        new_record = self._snapshots.get(new_full)
        if old_record is None or new_record is None:
            return self._fail(argv, "zfs diff: snapshot does not exist")
        override = self._diff_overrides.get((old_dataset, old_name, new_name))
        if override is not None:
            return self._ok(argv, override)
        mountpoint = os.fsencode(str(self._datasets[old_dataset]["mountpoint"]))
        if mountpoint.endswith(b"/"):
            mountpoint = mountpoint[:-1]
        old_tree: dict[bytes, bytes] = dict(old_record["tree"])  # type: ignore[arg-type]
        new_tree: dict[bytes, bytes] = dict(new_record["tree"])  # type: ignore[arg-type]

        def absolute(relative: bytes) -> bytes:
            return escape_zfs_path(mountpoint + b"/" + relative)

        output = bytearray()
        for relative in sorted(set(old_tree) - set(new_tree)):
            output += b"-\tF\t" + absolute(relative) + b"\n"
        for relative in sorted(set(new_tree) - set(old_tree)):
            output += b"+\tF\t" + absolute(relative) + b"\n"
        for relative in sorted(set(old_tree) & set(new_tree)):
            if old_tree[relative] != new_tree[relative]:
                output += b"M\tF\t" + absolute(relative) + b"\n"
        return self._ok(argv, bytes(output))

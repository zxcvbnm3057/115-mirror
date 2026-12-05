"""Safe CLI adapter around OpenZFS userland.

All ZFS interaction lives here (requirement 2.2): the adapter builds fixed
argument arrays, never uses a shell, validates every user-controlled name and
keeps destructive operations restricted to a single, explicitly configured
snapshot of the configured dataset.  ``zfs diff -FH`` parsing preserves path
bytes and reverses libzfs' ``\\ooo o`` escaping.

Environment failures are reported through :class:`ZfsEnvironment` instead of
being raised, because the service must pause scheduling and show a reason
(requirement 2.2).  Command failures, hold failures and path escapes raise the
typed errors defined below.
"""

from __future__ import annotations

import contextlib
import os
import re
import subprocess
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from typing import Protocol

from app.config import ZfsSettings
from app.errors import ValidationError, ZfsEnvironmentError, ZfsError, ZfsHoldError
from app.utils.time import UTC, utc_now, utc_stamp

TASK_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
_PROPERTY_RE = re.compile(r"^[A-Za-z][A-Za-z0-9:_-]*$")
_LINK_DELTA_RE = re.compile(rb"\(([+-])(\d{1,9})\)")
_FILE_TYPE_BYTES = frozenset(c.encode("ascii") for c in "BC/>|@P=F?")
_CHANGE_TYPES = {
    b"+": "ADDED",
    b"-": "REMOVED",
    b"M": "MODIFIED",
    b"R": "RENAMED",
}


class ZfsDiffType(StrEnum):
    """Normalised change type for one ``zfs diff -FH`` entry."""

    ADDED = "ADDED"
    REMOVED = "REMOVED"
    MODIFIED = "MODIFIED"
    RENAMED = "RENAMED"


@dataclass(frozen=True, slots=True)
class CommandResult:
    """Raw result of one CLI invocation."""

    argv: tuple[str, ...]
    returncode: int
    stdout: bytes = b""
    stderr: bytes = b""


class CommandRunner(Protocol):
    """Injection point for tests and the in-memory mock backend."""

    def run(
        self, argv: Sequence[str], *, timeout: float | None = None
    ) -> CommandResult: ...


class SubprocessRunner:
    """Run ``argv`` directly (``shell=False``) and return raw bytes."""

    def run(
        self, argv: Sequence[str], *, timeout: float | None = None
    ) -> CommandResult:
        args = tuple(str(arg) for arg in argv)
        try:
            completed = subprocess.run(
                args,
                capture_output=True,
                timeout=timeout,
                shell=False,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise ZfsCommandError(
                f"command timed out after {timeout}s: {' '.join(args)}",
                argv=args,
                returncode=None,
                stdout=exc.stdout or b"",
                stderr=exc.stderr or b"",
            ) from exc
        except OSError as exc:
            raise ZfsCommandError(
                f"cannot execute {args[0]}: {exc}",
                argv=args,
                returncode=None,
                stderr=str(exc).encode("utf-8", "replace"),
            ) from exc
        return CommandResult(
            argv=args,
            returncode=completed.returncode,
            stdout=completed.stdout,
            stderr=completed.stderr,
        )


class ZfsCommandError(ZfsError):
    """A ZFS command returned a non-zero status or could not be executed."""

    code = "ZFS_COMMAND"
    http_status = 500

    def __init__(
        self,
        message: str = "",
        *,
        argv: Sequence[str] = (),
        returncode: int | None = None,
        stdout: bytes = b"",
        stderr: bytes = b"",
    ) -> None:
        self.argv = tuple(str(arg) for arg in argv)
        self.returncode = returncode
        self.stdout = bytes(stdout)
        self.stderr = bytes(stderr)
        details = {
            "argv": list(self.argv),
            "returncode": returncode,
            "stderr": self.stderr.decode("utf-8", "replace")[:2000],
        }
        super().__init__(message or "zfs command failed", details=details)


class ZfsDiffParseError(ZfsError):
    """``zfs diff`` output could not be parsed; callers must fall back to a scan."""

    code = "ZFS_DIFF_PARSE"
    http_status = 500


class ZfsPathError(ZfsError):
    """A snapshot mount path is missing, unreadable or escapes its root."""

    code = "ZFS_PATH"
    http_status = 500


@dataclass(frozen=True, slots=True)
class ZfsDiffEntry:
    """One parsed ``zfs diff -FH`` line.

    ``path`` and ``new_path`` are raw bytes relative to the dataset mountpoint
    (absolute with the mountpoint prefix as emitted by ZFS).  ``file_type`` is
    the optional ``-F`` type letter.  ``link_delta`` is set for hardlink count
    changes (``M`` lines with ``(+N)``/``(-N)``).
    """

    kind: ZfsDiffType
    path: bytes
    new_path: bytes | None = None
    file_type: str | None = None
    link_delta: int | None = None
    raw: bytes = b""


@dataclass(frozen=True, slots=True)
class SnapshotInfo:
    """Identity of one ZFS snapshot of the configured dataset."""

    dataset: str
    name: str
    full_name: str
    guid: str
    creation_ns: int
    holds: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ZfsEnvironment:
    """Result of the startup environment check (never raises for these)."""

    ok: bool
    zfs_version: str
    device_present: bool
    dataset_guid: str | None
    mountpoint: str | None
    snapdir: str | None
    snapshot_dir_readable: bool
    problems: tuple[str, ...]


# ---------------------------------------------------------------------------
# Validation helpers
# ---------------------------------------------------------------------------


def _has_forbidden_control(value: str) -> bool:
    return any(ch.isspace() or ord(ch) < 0x20 or ch == "\x7f" for ch in value)


def validate_dataset(dataset: str) -> str:
    """Validate a dataset path (no options, whitespace, NUL or ``@``)."""
    if not isinstance(dataset, str) or not dataset:
        raise ValidationError("dataset must be a non-empty string")
    if dataset.startswith("-"):
        raise ValidationError(f"dataset must not start with '-': {dataset!r}")
    if "\x00" in dataset or _has_forbidden_control(dataset):
        raise ValidationError("dataset must not contain whitespace or control characters")
    if "@" in dataset:
        raise ValidationError("dataset must not contain '@'")
    if dataset.startswith("/") or dataset.endswith("/"):
        raise ValidationError(f"invalid dataset path: {dataset!r}")
    for component in dataset.split("/"):
        if component in {"", ".", ".."}:
            raise ValidationError(f"invalid dataset path component in {dataset!r}")
    return dataset


def validate_snapshot_component(value: str, *, field: str = "snapshot name") -> str:
    """Validate a single ZFS snapshot name component."""
    if not isinstance(value, str) or not value:
        raise ValidationError(f"{field} must be a non-empty string")
    if len(value) > 255:
        raise ValidationError(f"{field} must be at most 255 characters")
    if value.startswith("-"):
        raise ValidationError(f"{field} must not start with '-'")
    if _has_forbidden_control(value):
        raise ValidationError(f"{field} must not contain whitespace or control characters")
    if any(ch in value for ch in "/@#") or "\x00" in value:
        raise ValidationError(f"{field} contains a forbidden character")
    if value in {".", ".."}:
        raise ValidationError(f"{field} must not be '.' or '..'")
    return value


def validate_snapshot_full_name(full_name: str) -> tuple[str, str]:
    """Split and validate ``dataset@snapshot``; return ``(dataset, name)``."""
    if not isinstance(full_name, str) or "@" not in full_name:
        raise ValidationError(f"invalid snapshot name: {full_name!r}")
    dataset, _, name = full_name.partition("@")
    return validate_dataset(dataset), validate_snapshot_component(name)


def validate_hold_tag(tag: str) -> str:
    """Validate a ``zfs hold`` tag."""
    if not isinstance(tag, str) or not tag:
        raise ValidationError("hold tag must be a non-empty string")
    if len(tag) > 256:
        raise ValidationError("hold tag must be at most 256 characters")
    if tag.startswith("-"):
        raise ValidationError("hold tag must not start with '-'")
    if _has_forbidden_control(tag) or "\x00" in tag:
        raise ValidationError("hold tag must not contain whitespace or control characters")
    return tag


def validate_property(prop: str) -> str:
    """Validate a ZFS property name."""
    if not isinstance(prop, str) or not _PROPERTY_RE.fullmatch(prop):
        raise ValidationError(f"invalid ZFS property name: {prop!r}")
    return prop


def snapshot_name(prefix: str, task_id: str, when: datetime | None = None) -> str:
    """Build ``<prefix>-<task_id>-<YYYYmmddTHHMMSSZ>`` (UTC)."""
    if not isinstance(prefix, str) or not prefix:
        raise ValidationError("snapshot prefix must be a non-empty string")
    validate_snapshot_component(prefix, field="snapshot prefix")
    if not isinstance(task_id, str) or not TASK_ID_RE.fullmatch(task_id):
        raise ValidationError(
            "task_id must match [A-Za-z0-9][A-Za-z0-9_.-]{0,63}", details={"task_id": task_id}
        )
    moment = when or utc_now()
    moment = (
        moment.replace(tzinfo=UTC)
        if moment.tzinfo is None
        else moment.astimezone(UTC)
    )
    name = f"{prefix}-{task_id}-{utc_stamp(moment)}"
    return validate_snapshot_component(name)


# ---------------------------------------------------------------------------
# Diff / holds parsing
# ---------------------------------------------------------------------------


def unescape_zfs_path(raw: bytes) -> bytes:
    """Decode libzfs escaped path bytes.

    libzfs emits bytes outside printable ASCII (and space/backslash) as
    ``\\`` + four octal digits + ``o``.  This decoder also accepts 1-3 octal
    digits and ``\\xHH`` for interoperability, and preserves unknown escapes.
    """
    result = bytearray()
    index = 0
    length = len(raw)
    while index < length:
        byte = raw[index]
        if byte != 0x5C:  # backslash
            result.append(byte)
            index += 1
            continue
        if index + 1 >= length:
            result.append(byte)
            break
        following = raw[index + 1]
        if following == 0x5C:
            result.append(0x5C)
            index += 2
            continue
        if following in (0x78, 0x58):  # x / X
            if index + 3 < length and _is_hex(raw[index + 2]) and _is_hex(raw[index + 3]):
                result.append(int(raw[index + 2 : index + 4], 16))
                index += 4
                continue
            result.append(0x5C)
            index += 1
            continue
        if 0x30 <= following <= 0x37:  # octal digit
            end = index + 1
            limit = min(length, index + 5)
            while end < limit and 0x30 <= raw[end] <= 0x37:
                end += 1
            digits = raw[index + 1 : end]
            if len(digits) == 4:
                if end < length and raw[end] == 0x6F:  # trailing 'o'
                    value = int(digits, 8)
                    index = end + 1
                elif int(digits, 8) <= 0xFF:
                    value = int(digits, 8)
                    index = end
                else:
                    # Ambiguous (e.g. \1010): treat as 3 octal digits + literal.
                    digits = digits[:3]
                    value = int(digits, 8)
                    index = index + 1 + 3
            else:
                value = int(digits, 8)
                index = end
            result.append(value & 0xFF)
            continue
        # Unknown escape: keep the backslash, process the next byte normally.
        result.append(0x5C)
        index += 1
    return bytes(result)


def _is_hex(byte: int) -> bool:
    return (
        0x30 <= byte <= 0x39 or 0x41 <= byte <= 0x46 or 0x61 <= byte <= 0x66
    )


def _decode(raw: bytes) -> str:
    return raw.decode("utf-8", "surrogateescape")


def _parse_diff_line(line: bytes) -> ZfsDiffEntry:
    fields = line.split(b"\t")
    if len(fields) < 2:
        raise ZfsDiffParseError(
            f"malformed zfs diff line: {line!r}",
            details={"line": line.decode("utf-8", "replace")[:500]},
        )
    raw_kind = fields[0]
    kind_value = _CHANGE_TYPES.get(raw_kind)
    if kind_value is None:
        raise ZfsDiffParseError(
            f"unknown zfs diff change type {raw_kind!r}",
            details={"line": line.decode("utf-8", "replace")[:500]},
        )
    has_type = (
        len(fields) >= 3
        and len(fields[1]) == 1
        and fields[1] in _FILE_TYPE_BYTES
    )
    offset = 2 if has_type else 1
    if len(fields) <= offset:
        raise ZfsDiffParseError(
            f"zfs diff line is missing its path: {line!r}",
            details={"line": line.decode("utf-8", "replace")[:500]},
        )
    path = unescape_zfs_path(fields[offset])
    if not path:
        raise ZfsDiffParseError("zfs diff line has an empty path")
    if not path.startswith(b"/"):
        raise ZfsDiffParseError(
            f"zfs diff line has a non-absolute path: {line!r}"
        )
    file_type = _decode(fields[1]) if has_type else None
    extra = fields[offset + 1 :]
    new_path: bytes | None = None
    link_delta: int | None = None
    if kind_value == ZfsDiffType.RENAMED.value:
        if len(extra) != 1:
            raise ZfsDiffParseError(
                f"rename line must have exactly one new path: {line!r}"
            )
        new_path = unescape_zfs_path(extra[0])
        if not new_path.startswith(b"/"):
            raise ZfsDiffParseError(
                f"rename line has a non-absolute new path: {line!r}"
            )
    elif kind_value == ZfsDiffType.MODIFIED.value and extra:
        if len(extra) != 1:
            raise ZfsDiffParseError(
                f"unexpected extra columns in zfs diff line: {line!r}"
            )
        match = _LINK_DELTA_RE.fullmatch(extra[0])
        if match is None:
            raise ZfsDiffParseError(
                f"invalid hardlink delta {extra[0]!r} in zfs diff line"
            )
        delta = int(match.group(2))
        link_delta = -delta if match.group(1) == b"-" else delta
    elif extra:
        raise ZfsDiffParseError(
            f"unexpected extra columns in zfs diff line: {line!r}"
        )
    return ZfsDiffEntry(
        kind=ZfsDiffType(kind_value),
        path=path,
        new_path=new_path,
        file_type=file_type,
        link_delta=link_delta,
        raw=line,
    )


def parse_zfs_diff(stdout: bytes) -> list[ZfsDiffEntry]:
    """Parse scripted ``zfs diff -FH`` output into typed entries.

    Malformed lines raise :class:`ZfsDiffParseError`; the caller must then run a
    full verification scan rather than trusting an incomplete diff
    (requirement 3.3).
    """
    entries: list[ZfsDiffEntry] = []
    for raw_line in stdout.split(b"\n"):
        line = raw_line[:-1] if raw_line.endswith(b"\r") else raw_line
        if not line:
            continue
        entries.append(_parse_diff_line(line))
    return entries


def parse_zfs_holds(stdout: bytes) -> dict[str, str]:
    """Parse ``zfs holds -H`` output into ``tag -> timestamp``."""
    holds: dict[str, str] = {}
    for raw_line in stdout.split(b"\n"):
        line = raw_line[:-1] if raw_line.endswith(b"\r") else raw_line
        if not line:
            continue
        if line.upper().startswith(b"NAME\tTAG\tTIMESTAMP"):
            continue
        fields = line.split(b"\t")
        if len(fields) < 2:
            continue
        tag = _decode(fields[1])
        timestamp = _decode(fields[2]) if len(fields) >= 3 else ""
        holds[tag] = timestamp
    return holds


def _is_within(path: Path, root: Path) -> bool:
    """True when ``path`` (already resolved) is ``root`` or below it."""
    try:
        return os.path.commonpath([os.fspath(path), os.fspath(root)]) == os.fspath(root)
    except ValueError:
        return False


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


class ZfsAdapter:
    """ZFS lifecycle operations for one configured dataset.

    Args:
        settings: Immutable ZFS configuration.
        runner: Command runner; defaults to :class:`SubprocessRunner` (or a
            self-registered :class:`~app.snapshot.mock.MockZfsRunner` when
            ``settings.mock`` is true).
        device_path: Host ZFS control device checked by ``check_environment``.
    """

    def __init__(
        self,
        settings: ZfsSettings,
        runner: CommandRunner | None = None,
        *,
        device_path: Path = Path("/dev/zfs"),
    ) -> None:
        self.settings = settings
        if settings.ssh_target and os.environ.get("NASB_ZFS_SSH_TEST") != "1":
            raise ZfsEnvironmentError(
                "SSH ZFS transport is test-only (zfsbox); it is disabled in "
                "production. Use local /dev/zfs or a production-supported "
                "deployment path."
            )
        self.dataset = settings.dataset
        self.hold_tag = settings.hold_tag
        self.prefix = settings.snapshot_prefix
        self.timeout = settings.command_timeout_seconds
        self.device_path = Path(device_path)
        if runner is None:
            if settings.mock:
                from app.snapshot.mock import MockZfsRunner

                mock_runner = MockZfsRunner()
                if settings.dataset:
                    mock_runner.set_dataset(settings.dataset)
                runner = mock_runner
            else:
                runner = SubprocessRunner()
        self.runner = runner

    # -- command plumbing -------------------------------------------------

    @property
    def binary(self) -> str:
        return self.settings.binary

    def _invoke(
        self, args: Sequence[str], *, timeout: float | None = None
    ) -> CommandResult:
        if self.settings.ssh_target:
            ssh: list[str] = [
                "ssh",
                "-o",
                "BatchMode=yes",
                "-o",
                "LogLevel=ERROR",
                "-o",
                "ConnectTimeout=15",
                "-p",
                str(self.settings.ssh_port),
            ]
            if self.settings.ssh_identity_file is not None:
                ssh += ["-i", os.fspath(self.settings.ssh_identity_file)]
            if self.settings.ssh_known_hosts is not None:
                ssh += [
                    "-o",
                    f"UserKnownHostsFile={os.fspath(self.settings.ssh_known_hosts)}",
                ]
            if not self.settings.ssh_strict_host_key:
                ssh += ["-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null"]
            ssh += [
                self.settings.ssh_target,
                "--",
                self.binary,
                *(str(arg) for arg in args),
            ]
            argv = tuple(ssh)
        else:
            argv = (self.binary, *(str(arg) for arg in args))
        if any("\x00" in arg for arg in argv):
            raise ZfsError("refusing to execute a command containing NUL")
        return self.runner.run(
            argv, timeout=self.timeout if timeout is None else timeout
        )

    def _run(self, args: Sequence[str], *, timeout: float | None = None) -> CommandResult:
        result = self._invoke(args, timeout=timeout)
        if result.returncode != 0:
            stderr = result.stderr.decode("utf-8", "replace").strip()
            message = (
                f"{' '.join(result.argv)} failed with exit code {result.returncode}"
            )
            if stderr:
                message = f"{message}: {stderr[:1000]}"
            raise ZfsCommandError(
                message,
                argv=result.argv,
                returncode=result.returncode,
                stdout=result.stdout,
                stderr=result.stderr,
            )
        return result

    # -- validation -------------------------------------------------------

    def _require_dataset(self) -> str:
        if not self.dataset:
            raise ZfsEnvironmentError("no ZFS dataset is configured")
        return validate_dataset(self.dataset)

    def _validate_object_name(self, name: str) -> str:
        if not isinstance(name, str) or not name:
            raise ValidationError("ZFS object name must be a non-empty string")
        if "@" in name:
            dataset, component = validate_snapshot_full_name(name)
            return f"{dataset}@{component}"
        return validate_dataset(name)

    def _resolve_snapshot(
        self, snapshot: str | SnapshotInfo
    ) -> tuple[str, str, str]:
        """Return ``(dataset, name, full_name)`` for a configured snapshot."""
        dataset = self._require_dataset()
        if isinstance(snapshot, SnapshotInfo):
            candidate = snapshot.full_name
        elif isinstance(snapshot, str):
            candidate = snapshot
        else:
            raise ValidationError("snapshot must be a name, full name or SnapshotInfo")
        if "@" in candidate:
            other_dataset, name = validate_snapshot_full_name(candidate)
            if other_dataset != dataset:
                raise ZfsError(
                    f"snapshot {candidate!r} belongs to {other_dataset!r}, "
                    f"not the configured dataset {dataset!r}"
                )
        else:
            name = validate_snapshot_component(candidate)
        return dataset, name, f"{dataset}@{name}"

    # -- properties -------------------------------------------------------

    def get_property(self, name: str, prop: str) -> str:
        """Return a ZFS property value (``''``/``'-'`` means unset)."""
        prop = validate_property(prop)
        name = self._validate_object_name(name)
        return self._get_property(name, prop, parseable=False)

    def _get_property(self, name: str, prop: str, *, parseable: bool) -> str:
        args = ["get", "-H"]
        if parseable:
            args.append("-p")
        args += ["-o", "value", prop, name]
        result = self._run(args)
        return result.stdout.decode("utf-8", "surrogateescape").strip()

    def _snapshot_creation_ns(self, full_name: str) -> int:
        raw = self._get_property(full_name, "creation", parseable=True)
        try:
            seconds = int(raw)
        except (TypeError, ValueError) as exc:
            raise ZfsError(
                f"unexpected creation value for {full_name}: {raw!r}"
            ) from exc
        if seconds < 0:
            raise ZfsError(f"unexpected negative creation value for {full_name}: {raw}")
        return seconds * 1_000_000_000

    def _snapshot_guid(self, full_name: str) -> str:
        guid = self._get_property(full_name, "guid", parseable=True)
        if not guid or guid == "-":
            raise ZfsError(f"cannot read GUID of snapshot {full_name}")
        return guid

    def dataset_guid(self) -> str:
        """Return the configured dataset GUID as a string."""
        dataset = self._require_dataset()
        guid = self.get_property(dataset, "guid")
        if not guid or guid == "-":
            raise ZfsError(f"cannot read GUID of dataset {dataset}")
        return guid

    def version_info(self) -> dict[str, object]:
        """Best-effort tool/device version information for logs and the UI."""
        info: dict[str, object] = {
            "binary": self.binary,
            "mock": bool(self.settings.mock),
            "device_path": str(self.device_path),
            "device_present": bool(
                self.settings.mock
                or self.settings.ssh_target
                or self.device_path.exists()
            ),
            "ssh_target": self.settings.ssh_target,
            "dataset": self.dataset,
        }
        try:
            result = self._invoke(["version"])
        except ZfsError as exc:
            info.update(version="", error=exc.message)
            return info
        text = result.stdout.decode("utf-8", "replace").strip()
        info["raw"] = text
        info["returncode"] = result.returncode
        info["version"] = next(
            (line.strip() for line in text.splitlines() if line.strip()), ""
        )
        return info

    # -- environment ------------------------------------------------------

    def _effective_mountpoint(self) -> str:
        if self.settings.mount_root is not None:
            return os.fspath(self.settings.mount_root)
        dataset = self._require_dataset()
        mountpoint = self.get_property(dataset, "mountpoint").strip()
        if not mountpoint or mountpoint in {"none", "-", "legacy"}:
            raise ZfsEnvironmentError(
                f"dataset {dataset!r} has no usable mountpoint ({mountpoint!r})"
            )
        if not os.path.isabs(mountpoint):
            raise ZfsEnvironmentError(
                f"dataset {dataset!r} mountpoint is not absolute: {mountpoint!r}"
            )
        return mountpoint

    def check_environment(self, *, require_snapshot_dir: bool = True) -> ZfsEnvironment:
        """Check CLI, device, dataset properties and snapshot path readability.

        Environment problems are collected in ``problems`` and never raised.
        """
        problems: list[str] = []
        device_present = bool(
            self.settings.mock
            or self.settings.ssh_target
            or self.device_path.exists()
        )
        if not device_present:
            problems.append(
                f"ZFS device {self.device_path} is missing; pass it to the "
                "container (privileged: true) or fix the deployment"
            )

        zfs_version = ""
        try:
            result = self._invoke(["version"])
        except ZfsError as exc:
            problems.append(f"cannot run {self.binary} version: {exc.message}")
        else:
            text = result.stdout.decode("utf-8", "replace").strip()
            if result.returncode != 0:
                stderr = result.stderr.decode("utf-8", "replace").strip()
                problems.append(
                    f"{self.binary} version failed with exit code "
                    f"{result.returncode}: {stderr[:500]}"
                )
            else:
                zfs_version = next(
                    (line.strip() for line in text.splitlines() if line.strip()), ""
                )
                if not zfs_version:
                    problems.append(f"{self.binary} version returned no output")

        if not self.dataset:
            problems.append("no ZFS dataset is configured")
            return ZfsEnvironment(
                ok=False,
                zfs_version=zfs_version,
                device_present=device_present,
                dataset_guid=None,
                mountpoint=None,
                snapdir=None,
                snapshot_dir_readable=False,
                problems=tuple(problems),
            )

        try:
            dataset = validate_dataset(self.dataset)
        except ValidationError as exc:
            problems.append(f"invalid dataset configuration: {exc.message}")
            return ZfsEnvironment(
                ok=False,
                zfs_version=zfs_version,
                device_present=device_present,
                dataset_guid=None,
                mountpoint=None,
                snapdir=None,
                snapshot_dir_readable=False,
                problems=tuple(problems),
            )

        dataset_guid: str | None = None
        try:
            guid = self.get_property(dataset, "guid")
        except ZfsError as exc:
            problems.append(f"cannot read dataset GUID: {exc.message}")
        else:
            if guid and guid != "-":
                dataset_guid = guid
            else:
                problems.append(f"dataset {dataset!r} has no GUID")

        property_mountpoint: str | None = None
        mountpoint: str | None = None
        try:
            property_mountpoint = self.get_property(dataset, "mountpoint").strip()
        except ZfsError as exc:
            problems.append(f"cannot read dataset mountpoint: {exc.message}")
        else:
            if self.settings.mount_root is not None:
                mountpoint = os.fspath(self.settings.mount_root)
            elif property_mountpoint in {"", "-", "none", "legacy"}:
                problems.append(
                    f"dataset {dataset!r} is not mounted "
                    f"(mountpoint={property_mountpoint!r})"
                )
            else:
                mountpoint = property_mountpoint

        snapdir: str | None = None
        try:
            snapdir = self.get_property(dataset, "snapdir").strip() or None
        except ZfsError as exc:
            problems.append(f"cannot read dataset snapdir: {exc.message}")

        snapshot_dir_readable = bool(self.settings.ssh_target)
        snapshot_path: Path | None = None
        if not self.settings.ssh_target and mountpoint and os.path.isabs(mountpoint):
            snapshot_path = Path(mountpoint) / ".zfs" / "snapshot"
            try:
                snapshot_dir_readable = snapshot_path.is_dir() and os.access(
                    snapshot_path, os.R_OK | os.X_OK
                )
            except OSError:
                snapshot_dir_readable = False

        if require_snapshot_dir and not self.settings.ssh_target:
            if self.settings.snapdir_required and snapdir == "disabled":
                problems.append(
                    f"dataset {dataset!r} has snapdir=disabled; set snapdir=hidden "
                    "so <mountpoint>/.zfs/snapshot is readable"
                )
            elif (
                mountpoint is not None
                and snapshot_path is not None
                and not snapshot_dir_readable
            ):
                problems.append(
                    f"snapshot directory {snapshot_path} is missing or not "
                    "readable; verify the dataset is mounted read-only in the "
                    "container and snapdir=hidden"
                )

        return ZfsEnvironment(
            ok=not problems,
            zfs_version=zfs_version,
            device_present=device_present,
            dataset_guid=dataset_guid,
            mountpoint=mountpoint,
            snapdir=snapdir,
            snapshot_dir_readable=snapshot_dir_readable,
            problems=tuple(problems),
        )

    # -- snapshot lifecycle ----------------------------------------------

    def create_snapshot(
        self, name: str, *, snapshot_guid_out: bool = False
    ) -> SnapshotInfo:
        """Create one snapshot and return its identity (GUID included).

        ``snapshot_guid_out`` is accepted for explicit call sites; the adapter
        always records the GUID because the baseline identity needs it.
        """
        dataset = self._require_dataset()
        component = validate_snapshot_component(name)
        full_name = f"{dataset}@{component}"
        self._run(["snapshot", full_name])
        guid = self._snapshot_guid(full_name)
        creation_ns = self._snapshot_creation_ns(full_name)
        return SnapshotInfo(
            dataset=dataset,
            name=component,
            full_name=full_name,
            guid=guid,
            creation_ns=creation_ns,
            holds=(),
        )

    def create_and_hold(self, name: str) -> SnapshotInfo:
        """Create a snapshot, pin it with the task tag, and return its identity.

        If pinning fails the just-created snapshot is destroyed before the
        :class:`ZfsHoldError` is re-raised so no unpinned snapshot is left
        behind (requirement 2.1).
        """
        info = self.create_snapshot(name)
        try:
            self.ensure_hold(info.full_name)
        except ZfsError as hold_error:
            with contextlib.suppress(ZfsError):
                self._run(["destroy", info.full_name])
            raise ZfsHoldError(
                f"cannot pin snapshot {info.full_name}: {hold_error.message}",
                details=hold_error.details,
            ) from hold_error
        return SnapshotInfo(
            dataset=info.dataset,
            name=info.name,
            full_name=info.full_name,
            guid=info.guid,
            creation_ns=info.creation_ns,
            holds=(self.hold_tag,),
        )

    def get_snapshot(self, name: str | SnapshotInfo) -> SnapshotInfo | None:
        """Return a snapshot by component/full name, or ``None`` if absent."""
        _, _, full_name = self._resolve_snapshot(name)
        result = self._invoke(
            [
                "list",
                "-H",
                "-p",
                "-o",
                "name,guid,creation",
                "-t",
                "snapshot",
                full_name,
            ]
        )
        if result.returncode != 0:
            return None
        for raw_line in result.stdout.split(b"\n"):
            line = raw_line.rstrip(b"\r")
            if not line:
                continue
            info = self._parse_snapshot_list_line(line, full_name)
            if info is not None:
                return info
        return None

    def _parse_snapshot_list_line(
        self, line: bytes, expected_full_name: str
    ) -> SnapshotInfo | None:
        fields = line.split(b"\t")
        if len(fields) < 3:
            raise ZfsError(
                f"unexpected zfs list output: {line.decode('utf-8', 'replace')!r}"
            )
        full_name = _decode(fields[0])
        if full_name != expected_full_name:
            return None
        dataset, _, component = full_name.partition("@")
        guid = _decode(fields[1]).strip()
        try:
            creation_ns = int(_decode(fields[2]).strip()) * 1_000_000_000
        except ValueError as exc:
            raise ZfsError(
                f"unexpected creation value for {full_name}: "
                f"{_decode(fields[2])!r}"
            ) from exc
        holds = tuple(sorted(self.holds(full_name)))
        return SnapshotInfo(
            dataset=dataset,
            name=component,
            full_name=full_name,
            guid=guid,
            creation_ns=creation_ns,
            holds=holds,
        )

    def list_snapshots(self, prefix: str | None = None) -> list[SnapshotInfo]:
        """List this dataset's snapshots, optionally filtered by name prefix."""
        if not self.dataset:
            return []
        dataset = self._require_dataset()
        name_prefix = prefix
        if name_prefix is not None and name_prefix.startswith(f"{dataset}@"):
            name_prefix = name_prefix[len(dataset) + 1 :]
        result = self._run(
            [
                "list",
                "-H",
                "-p",
                "-o",
                "name,guid,creation",
                "-t",
                "snapshot",
                "-d",
                "1",
                dataset,
            ]
        )
        snapshots: list[SnapshotInfo] = []
        for raw_line in result.stdout.split(b"\n"):
            line = raw_line.rstrip(b"\r")
            if not line:
                continue
            fields = line.split(b"\t")
            if len(fields) < 3:
                raise ZfsError(
                    f"unexpected zfs list output: "
                    f"{line.decode('utf-8', 'replace')!r}"
                )
            full_name = _decode(fields[0])
            if not full_name.startswith(f"{dataset}@"):
                continue
            component = full_name[len(dataset) + 1 :]
            if name_prefix is not None and not component.startswith(name_prefix):
                continue
            try:
                creation_ns = int(_decode(fields[2]).strip()) * 1_000_000_000
            except ValueError as exc:
                raise ZfsError(
                    f"unexpected creation value for {full_name}"
                ) from exc
            guid = _decode(fields[1]).strip()
            holds = tuple(sorted(self.holds(full_name)))
            snapshots.append(
                SnapshotInfo(
                    dataset=dataset,
                    name=component,
                    full_name=full_name,
                    guid=guid,
                    creation_ns=creation_ns,
                    holds=holds,
                )
            )
        return snapshots

    # -- holds ------------------------------------------------------------

    def holds(self, snapshot: str | SnapshotInfo) -> dict[str, str]:
        """Return ``tag -> timestamp`` holds of one snapshot."""
        _, _, full_name = self._resolve_snapshot(snapshot)
        result = self._run(["holds", "-H", full_name])
        return parse_zfs_holds(result.stdout)

    def hold(self, snapshot: str | SnapshotInfo, tag: str | None = None) -> None:
        """Add a hold tag and verify it is present afterwards."""
        hold_tag = validate_hold_tag(tag or self.hold_tag)
        _, _, full_name = self._resolve_snapshot(snapshot)
        try:
            self._run(["hold", hold_tag, full_name])
        except ZfsCommandError as exc:
            raise ZfsHoldError(
                f"cannot hold {full_name} with tag {hold_tag!r}: {exc.message}",
                details=exc.details,
            ) from exc
        try:
            current = self.holds(full_name)
        except ZfsError as exc:
            raise ZfsHoldError(
                f"cannot verify hold {hold_tag!r} on {full_name}: {exc.message}",
                details=exc.details,
            ) from exc
        if hold_tag not in current:
            raise ZfsHoldError(
                f"hold {hold_tag!r} is not visible on {full_name} after zfs hold"
            )

    def ensure_hold(
        self, snapshot: str | SnapshotInfo, tag: str | None = None
    ) -> None:
        """Idempotently ensure the hold tag is present."""
        hold_tag = validate_hold_tag(tag or self.hold_tag)
        _, _, full_name = self._resolve_snapshot(snapshot)
        try:
            current = self.holds(full_name)
        except ZfsCommandError as exc:
            raise ZfsHoldError(
                f"cannot read holds of {full_name}: {exc.message}",
                details=exc.details,
            ) from exc
        if hold_tag in current:
            return
        self.hold(full_name, hold_tag)

    def release(
        self,
        snapshot: str | SnapshotInfo,
        tag: str | None = None,
        *,
        allow_foreign: bool = False,
    ) -> None:
        """Release a hold; idempotent when the tag is already absent.

        Tags other than the configured task tag are refused unless
        ``allow_foreign=True`` is passed explicitly.
        """
        hold_tag = validate_hold_tag(tag or self.hold_tag)
        _, _, full_name = self._resolve_snapshot(snapshot)
        if hold_tag != self.hold_tag and not allow_foreign:
            raise ZfsError(
                f"refusing to release foreign hold tag {hold_tag!r} on "
                f"{full_name}; pass allow_foreign=True to override"
            )
        current = self.holds(full_name)
        if hold_tag not in current:
            return
        try:
            self._run(["release", hold_tag, full_name])
        except ZfsCommandError as exc:
            raise ZfsError(
                f"cannot release hold {hold_tag!r} on {full_name}: {exc.message}",
                details=exc.details,
            ) from exc
        current = self.holds(full_name)
        if hold_tag in current:
            raise ZfsError(
                f"hold {hold_tag!r} is still visible on {full_name} after release"
            )

    # -- destruction ------------------------------------------------------

    def destroy_snapshot(
        self,
        snapshot: str | SnapshotInfo,
        *,
        require_ours: bool = True,
        expected_guid: str | None = None,
    ) -> None:
        """Destroy exactly one snapshot; never recursive.

        Held snapshots are never destroyed.  With ``require_ours`` (the
        default) a still-present task hold is reported explicitly so callers
        release it first.  ``expected_guid`` additionally guards against GUID
        mismatches.  Already-absent snapshots are a no-op.
        """
        dataset, _, full_name = self._resolve_snapshot(snapshot)
        if dataset != self.dataset:
            raise ZfsError(
                f"refusing to destroy snapshot outside the configured dataset: {full_name}"
            )
        info = self.get_snapshot(full_name)
        if info is None:
            return
        if expected_guid is not None and str(expected_guid) != info.guid:
            raise ZfsError(
                f"snapshot {full_name} GUID mismatch: expected {expected_guid!r}, "
                f"found {info.guid!r}"
            )
        current = set(info.holds)
        if require_ours and self.hold_tag in current:
            raise ZfsError(
                f"snapshot {full_name} still holds the task tag "
                f"{self.hold_tag!r}; release it before destroying"
            )
        if current:
            raise ZfsError(
                f"refusing to destroy snapshot {full_name}; it has holds: "
                f"{', '.join(sorted(current))}"
            )
        try:
            self._run(["destroy", full_name])
        except ZfsCommandError as exc:
            raise ZfsError(
                f"cannot destroy snapshot {full_name}: {exc.message}",
                details=exc.details,
            ) from exc
        if self.get_snapshot(full_name) is not None:
            raise ZfsError(f"snapshot {full_name} still exists after zfs destroy")

    def cleanup_snapshot(
        self,
        snapshot: str | SnapshotInfo,
        *,
        release_ours: bool = True,
        expected_guid: str | None = None,
    ) -> None:
        """Release the task hold (when requested) then destroy one snapshot.

        Only for snapshots owned by this task; foreign holds block destruction.
        """
        _, _, full_name = self._resolve_snapshot(snapshot)
        info = self.get_snapshot(full_name)
        if info is None:
            return
        if expected_guid is not None and str(expected_guid) != info.guid:
            raise ZfsError(
                f"snapshot {full_name} GUID mismatch: expected {expected_guid!r}, "
                f"found {info.guid!r}"
            )
        if release_ours and self.hold_tag in info.holds:
            self.release(full_name, self.hold_tag)
        self.destroy_snapshot(full_name, require_ours=False)

    # -- diff -------------------------------------------------------------

    def diff(
        self, old_snapshot: str | SnapshotInfo, new_snapshot: str | SnapshotInfo
    ) -> list[ZfsDiffEntry]:
        """Return the parsed file-level diff between two snapshots."""
        old_dataset, _, old_full = self._resolve_snapshot(old_snapshot)
        new_dataset, _, new_full = self._resolve_snapshot(new_snapshot)
        if old_dataset != new_dataset:
            raise ZfsError(
                "zfs diff requires both snapshots to belong to the same dataset"
            )
        result = self._run(["diff", "-FH", old_full, new_full])
        return parse_zfs_diff(result.stdout)

    # -- mount paths ------------------------------------------------------

    def _snapshot_view_roots(self) -> list[tuple[str, Path]]:
        """Return configured snapshot-view roots in adaptive preference order."""
        mode = self.settings.snapshot_access
        if mode not in {"auto", "local", "nfs", "ssh"}:
            raise ZfsEnvironmentError(
                f"unsupported zfs.snapshot_access {mode!r}; expected auto/local/nfs/ssh"
            )
        candidates: list[tuple[str, Path]] = []
        if mode in {"auto", "nfs"}:
            if self.settings.nfs_mount_root is not None:
                candidates.append(("nfs", self.settings.nfs_mount_root))
            elif mode == "nfs":
                raise ZfsEnvironmentError(
                    "zfs.snapshot_access=nfs requires zfs.nfs_mount_root"
                )
        if mode in {"auto", "ssh"}:
            if self.settings.ssh_mount_root is not None:
                candidates.append(("ssh", self.settings.ssh_mount_root))
            elif mode == "ssh":
                raise ZfsEnvironmentError(
                    "zfs.snapshot_access=ssh requires zfs.ssh_mount_root"
                )
        if mode in {"auto", "local"}:
            candidates.append(("local", Path(self._effective_mountpoint())))
        seen: set[Path] = set()
        unique: list[tuple[str, Path]] = []
        for label, root in candidates:
            normalized = Path(os.path.realpath(root))
            if normalized in seen:
                continue
            seen.add(normalized)
            unique.append((label, root))
        return unique

    def snapshot_mount_path(
        self,
        snapshot: str | SnapshotInfo,
        *,
        subdir: bytes | str | None = None,
    ) -> Path:
        """Return a readable snapshot path through local/NFS/SSH view roots.

        ``zfs.snapshot_access=auto`` tries NFS, then SSHFS, then local.  The
        first root containing ``<root>/.zfs/snapshot/<name>`` wins; this lets a
        deployment use direct NFS when available and fall back to a remote
        shell-user SSH mount without changing the backup job.
        """
        dataset, name, _ = self._resolve_snapshot(snapshot)
        if self.settings.snapdir_required:
            snapdir = self.get_property(dataset, "snapdir").strip()
            if snapdir == "disabled":
                raise ZfsEnvironmentError(
                    f"dataset {dataset!r} has snapdir=disabled; the snapshot "
                    "entry <mountpoint>/.zfs/snapshot is unavailable. Set "
                    "snapdir=hidden (or visible) and restart the container."
                )
        attempts: list[str] = []
        for label, mount_root in self._snapshot_view_roots():
            snap_parent = Path(mount_root) / ".zfs" / "snapshot"
            root = snap_parent / name
            attempts.append(f"{label}:{root}")
            if not os.path.isdir(root):
                continue
            if not os.access(root, os.R_OK | os.X_OK):
                attempts[-1] += " (not readable)"
                continue
            root_real = Path(os.path.realpath(root))
            parent_real = Path(os.path.realpath(snap_parent))
            if not _is_within(root_real, parent_real):
                attempts[-1] += " (symlink escape)"
                continue
            if subdir is None or subdir == b"" or subdir == "":
                return root
            return self._resolve_subdir(root, root_real, subdir)
        raise ZfsPathError(
            "snapshot directory is missing or unreadable; tried: "
            + ", ".join(attempts)
        )

    def _resolve_subdir(self, root: Path, root_real: Path, subdir: bytes | str) -> Path:
        raw = subdir if isinstance(subdir, bytes) else os.fsencode(subdir)
        if not raw:
            return root
        if b"\x00" in raw:
            raise ZfsPathError("snapshot subdirectory must not contain NUL")
        if raw.startswith(b"/"):
            raise ZfsPathError("snapshot subdirectory must be relative")
        current = root
        for component in raw.split(b"/"):
            if component in {b"", b".", b".."}:
                raise ZfsPathError(
                    f"invalid snapshot subdirectory component: {component!r}"
                )
            current = current / os.fsdecode(component)
            if not os.path.lexists(current):
                raise ZfsPathError(f"snapshot subdirectory is missing: {current}")
            real = Path(os.path.realpath(current))
            if not _is_within(real, root_real):
                raise ZfsPathError(
                    f"snapshot path {current} escapes the snapshot root via a symlink"
                )
        return current

    def verify_snapshot_readable(self, snapshot: str | SnapshotInfo) -> bool:
        """Return True when the snapshot's ``.zfs/snapshot`` entry is usable."""
        try:
            path = self.snapshot_mount_path(snapshot)
        except (ZfsError, OSError):
            return False
        return os.access(path, os.R_OK | os.X_OK)

    def relative_path(self, entry_path: bytes) -> bytes:
        """Strip the dataset mountpoint prefix from a diff path.

        The boundary is respected: ``/mnt/tankish`` is not treated as a child of
        ``/mnt/tank``.  Paths outside the mountpoint are returned unchanged so
        callers can reject them explicitly.
        """
        mountpoint = self._effective_mountpoint()
        raw = bytes(entry_path)
        mountpoint_bytes = os.fsencode(mountpoint).rstrip(b"/") or b"/"
        if mountpoint_bytes == b"/":
            return raw[1:] if raw.startswith(b"/") else raw
        if raw == mountpoint_bytes:
            return b""
        prefix = mountpoint_bytes + b"/"
        if raw.startswith(prefix):
            return raw[len(prefix) :]
        return raw

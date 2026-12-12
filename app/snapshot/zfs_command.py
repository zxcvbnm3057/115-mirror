"""Fixed OpenZFS CLI commands and their subprocess boundary.

Public methods accept named operands and supply every subcommand and flag.
The caller owns policy such as dataset scope and snapshot GUID checks. Keep
the binary at a trusted, image-owned absolute path in deployments.
"""

from __future__ import annotations

import re
import subprocess
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol

from app.errors import ValidationError, ZfsError

_PROPERTY_RE = re.compile(r"[A-Za-z][A-Za-z0-9:_-]*")


def _has_forbidden_control(value: str) -> bool:
    return any(ch.isspace() or ord(ch) < 0x20 or ch == "\x7f" for ch in value)


def validate_dataset(dataset: str) -> str:
    """Validate one dataset path before using it as a CLI operand."""
    if not isinstance(dataset, str) or not dataset:
        raise ValidationError("dataset must be a non-empty string")
    if dataset.startswith("-"):
        raise ValidationError(f"dataset must not start with '-': {dataset!r}")
    if _has_forbidden_control(dataset):
        raise ValidationError("dataset must not contain whitespace or control characters")
    if "@" in dataset:
        raise ValidationError("dataset must not contain '@'")
    if any(ch in dataset for ch in "#,%"):
        raise ValidationError("dataset contains a forbidden character")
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
    if any(ch in value for ch in "/@#,%"):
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
    if _has_forbidden_control(tag):
        raise ValidationError("hold tag must not contain whitespace or control characters")
    return tag


def validate_property(prop: str) -> str:
    """Validate a ZFS property name."""
    if not isinstance(prop, str) or not _PROPERTY_RE.fullmatch(prop):
        raise ValidationError(f"invalid ZFS property name: {prop!r}")
    return prop


def validate_object_name(name: str) -> str:
    """Validate a dataset or snapshot name for a property read."""
    if not isinstance(name, str) or not name:
        raise ValidationError("ZFS object name must be a non-empty string")
    if "@" in name:
        validate_snapshot_full_name(name)
        return name
    return validate_dataset(name)


@dataclass(frozen=True, slots=True)
class CommandResult:
    """Raw result of one CLI invocation."""

    argv: tuple[str, ...]
    returncode: int
    stdout: bytes = b""
    stderr: bytes = b""


class CommandRunner(Protocol):
    """Test and in-memory backend interface for receiving the fixed argv."""

    def run(self, argv: Sequence[str], *, timeout: float | None = None) -> CommandResult: ...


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


class ZfsCommand:
    """Run a fixed set of ZFS operations with validated operands and raw output."""

    def __init__(
        self,
        *,
        binary: str = "/sbin/zfs",
        timeout: float | None = 60.0,
        runner: CommandRunner | None = None,
    ) -> None:
        self.binary = binary
        self._timeout = timeout
        self._runner = runner

    def version(self, *, check: bool = True) -> CommandResult:
        return self._run("version", check=check)

    def get_property(self, name: str, prop: str, *, parseable: bool = False) -> CommandResult:
        prop = validate_property(prop)
        name = validate_object_name(name)
        if parseable:
            return self._run("get", "-H", "-p", "-o", "value", prop, name)
        return self._run("get", "-H", "-o", "value", prop, name)

    def snapshot(self, full_name: str) -> CommandResult:
        validate_snapshot_full_name(full_name)
        return self._run("snapshot", full_name)

    def list_snapshot(self, full_name: str, *, check: bool = True) -> CommandResult:
        validate_snapshot_full_name(full_name)
        return self._run(
            "list", "-H", "-p", "-o", "name,guid,creation", "-t", "snapshot", full_name,
            check=check,
        )

    def list_snapshots(self, dataset: str) -> CommandResult:
        return self._run(
            "list", "-H", "-p", "-o", "name,guid,creation", "-t", "snapshot",
            "-d", "1", validate_dataset(dataset),
        )

    def list_datasets(self) -> CommandResult:
        """List ZFS filesystems visible to the configured binary."""
        return self._run("list", "-H", "-o", "name", "-t", "filesystem")

    def holds(self, full_name: str) -> CommandResult:
        validate_snapshot_full_name(full_name)
        return self._run("holds", "-H", full_name)

    def hold(self, full_name: str, tag: str) -> CommandResult:
        validate_snapshot_full_name(full_name)
        return self._run("hold", validate_hold_tag(tag), full_name)

    def release(self, full_name: str, tag: str) -> CommandResult:
        validate_snapshot_full_name(full_name)
        return self._run("release", validate_hold_tag(tag), full_name)

    def destroy(self, full_name: str) -> CommandResult:
        validate_snapshot_full_name(full_name)
        return self._run("destroy", full_name)

    def diff(self, old_full_name: str, new_full_name: str) -> CommandResult:
        old_dataset, _ = validate_snapshot_full_name(old_full_name)
        new_dataset, _ = validate_snapshot_full_name(new_full_name)
        if old_dataset != new_dataset:
            raise ZfsError("zfs diff requires both snapshots to belong to the same dataset")
        return self._run("diff", "-FH", old_full_name, new_full_name)

    def _run(self, *args: str, check: bool = True) -> CommandResult:
        argv = (self.binary, *args)
        if any("\x00" in arg for arg in argv):
            raise ZfsError("refusing to execute a command containing NUL")
        if self._runner is not None:
            result = self._runner.run(argv, timeout=self._timeout)
        else:
            try:
                completed = subprocess.run(
                    argv, capture_output=True, timeout=self._timeout, shell=False, check=False,
                )
            except subprocess.TimeoutExpired as exc:
                raise ZfsCommandError(
                    f"command timed out after {self._timeout}s: {' '.join(argv)}",
                    argv=argv,
                    stdout=exc.stdout or b"",
                    stderr=exc.stderr or b"",
                ) from exc
            except OSError as exc:
                raise ZfsCommandError(
                    f"cannot execute {self.binary}: {exc}",
                    argv=argv,
                    stderr=str(exc).encode("utf-8", "replace"),
                ) from exc
            result = CommandResult(argv, completed.returncode, completed.stdout, completed.stderr)
        if check and result.returncode != 0:
            stderr = result.stderr.decode("utf-8", "replace").strip()
            message = f"{' '.join(result.argv)} failed with exit code {result.returncode}"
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

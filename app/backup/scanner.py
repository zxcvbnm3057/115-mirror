"""Bounded-memory snapshot tree scanner used by the backup executor."""

from __future__ import annotations

import os
import stat
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path

from app.backup.acl import AclReadError, read_acl
from app.database.schema import AclType


@dataclass(frozen=True, slots=True)
class ScannedEntry:
    path: bytes
    entry_type: str
    mode: int
    uid: int
    gid: int
    mtime_ns: int
    ctime_ns: int
    birthtime_ns: int | None
    inode: int
    nlink: int
    size: int = 0
    link_target: bytes | None = None
    data_path: bytes | None = None
    acl_type: str = AclType.NONE
    acl_blob: bytes | None = None


@dataclass(frozen=True, slots=True)
class ScanReport:
    entries: int
    skipped_mounts: tuple[bytes, ...]
    skipped_special: tuple[bytes, ...]
    errors: tuple[str, ...]


class SnapshotScanner:
    """Walk a read-only snapshot without following symlinks.

    Child dataset mount points encountered inside the tree are skipped and
    reported; they are independent boundaries in the requirements.
    """

    def __init__(
        self,
        root: str | Path,
        *,
        progress: Callable[[int], None] | None = None,
    ) -> None:
        self.root = Path(root)
        self.progress = progress
        self.skipped_mounts: list[bytes] = []
        self.skipped_special: list[bytes] = []
        self.errors: list[str] = []

    def _acl(self, path, *, is_dir: bool) -> tuple[str, bytes | None]:
        try:
            data = read_acl(path, is_dir=is_dir)
            return data.acl_type, data.blob
        except AclReadError as exc:
            self.errors.append(f"{path!r}: ACL read failed: {exc}")
            return AclType.NONE, None

    def scan(self) -> Iterator[ScannedEntry]:
        root_bytes = os.fsencode(self.root)
        stack: list[tuple[bytes, bytes]] = [(root_bytes, b"")]
        while stack:
            directory, relative = stack.pop()
            try:
                with os.scandir(directory) as iterator:
                    entries = sorted(iterator, key=lambda item: item.name)
            except OSError as exc:
                self.errors.append(f"{directory!r}: {exc}")
                continue
            for entry in entries:
                path = relative + b"/" + entry.name
                if entry.name == b".zfs":
                    # ZFS control/snapshot directory is not user data.
                    self.skipped_special.append(path)
                    continue
                try:
                    st = os.lstat(entry.path)
                except OSError as exc:
                    self.errors.append(f"{path!r}: {exc}")
                    continue
                mode = st.st_mode
                if stat.S_ISDIR(mode):
                    if os.path.ismount(entry.path):
                        self.skipped_mounts.append(path)
                        continue
                    acl_type, acl_blob = self._acl(entry.path, is_dir=True)
                    yield ScannedEntry(
                        path=path,
                        entry_type="DIRECTORY",
                        mode=stat.S_IMODE(mode),
                        uid=st.st_uid,
                        gid=st.st_gid,
                        mtime_ns=st.st_mtime_ns,
                        ctime_ns=st.st_ctime_ns,
                        birthtime_ns=getattr(st, "st_birthtime_ns", None),
                        inode=st.st_ino,
                        nlink=st.st_nlink,
                        acl_type=acl_type,
                        acl_blob=acl_blob,
                    )
                    stack.append((entry.path, path))
                    continue
                if stat.S_ISLNK(mode):
                    try:
                        target = os.readlink(entry.path)
                    except OSError as exc:
                        self.errors.append(f"{path!r}: {exc}")
                        continue
                    acl_type, acl_blob = self._acl(entry.path, is_dir=False)
                    yield ScannedEntry(
                        path=path,
                        entry_type="SYMLINK",
                        mode=stat.S_IMODE(mode),
                        uid=st.st_uid,
                        gid=st.st_gid,
                        mtime_ns=st.st_mtime_ns,
                        ctime_ns=st.st_ctime_ns,
                        birthtime_ns=getattr(st, "st_birthtime_ns", None),
                        inode=st.st_ino,
                        nlink=st.st_nlink,
                        link_target=target,
                        acl_type=acl_type,
                        acl_blob=acl_blob,
                    )
                    continue
                if stat.S_ISREG(mode):
                    acl_type, acl_blob = self._acl(entry.path, is_dir=False)
                    yield ScannedEntry(
                        path=path,
                        entry_type="FILE",
                        mode=stat.S_IMODE(mode),
                        uid=st.st_uid,
                        gid=st.st_gid,
                        mtime_ns=st.st_mtime_ns,
                        ctime_ns=st.st_ctime_ns,
                        birthtime_ns=getattr(st, "st_birthtime_ns", None),
                        inode=st.st_ino,
                        nlink=st.st_nlink,
                        size=st.st_size,
                        data_path=entry.path,
                        acl_type=acl_type,
                        acl_blob=acl_blob,
                    )
                    if self.progress is not None:
                        self.progress(1)
                    continue
                self.skipped_special.append(path)


    def scan_paths(self, relative_paths: Iterable[bytes]) -> Iterator[ScannedEntry]:
        """Scan exact candidate paths (used by incremental zfs diff mode)."""
        root_bytes = os.fsencode(self.root)
        for relative in relative_paths:
            parts = [part for part in relative.split(b"/") if part]
            if not parts or any(part in (b".", b"..") for part in parts):
                self.errors.append(f"invalid diff path: {relative!r}")
                continue
            path = b"/" + b"/".join(parts)
            full = os.path.join(root_bytes, *parts)
            try:
                st = os.lstat(full)
            except FileNotFoundError:
                self.errors.append(f"candidate disappeared: {path!r}")
                continue
            except OSError as exc:
                self.errors.append(f"{path!r}: {exc}")
                continue
            mode = st.st_mode
            if stat.S_ISDIR(mode):
                self.errors.append(f"directory candidate requires full scan: {path!r}")
                continue
            acl_type, acl_blob = self._acl(full, is_dir=False)
            if stat.S_ISLNK(mode):
                try:
                    target = os.readlink(full)
                except OSError as exc:
                    self.errors.append(f"{path!r}: {exc}")
                    continue
                yield ScannedEntry(
                    path=path, entry_type="SYMLINK", mode=stat.S_IMODE(mode),
                    uid=st.st_uid, gid=st.st_gid, mtime_ns=st.st_mtime_ns,
                    ctime_ns=st.st_ctime_ns,
                    birthtime_ns=getattr(st, "st_birthtime_ns", None),
                    inode=st.st_ino, nlink=st.st_nlink, link_target=target,
                    acl_type=acl_type, acl_blob=acl_blob,
                )
            elif stat.S_ISREG(mode):
                yield ScannedEntry(
                    path=path, entry_type="FILE", mode=stat.S_IMODE(mode),
                    uid=st.st_uid, gid=st.st_gid, mtime_ns=st.st_mtime_ns,
                    ctime_ns=st.st_ctime_ns,
                    birthtime_ns=getattr(st, "st_birthtime_ns", None),
                    inode=st.st_ino, nlink=st.st_nlink, size=st.st_size,
                    data_path=full, acl_type=acl_type, acl_blob=acl_blob,
                )
                if self.progress is not None:
                    self.progress(1)
            else:
                self.skipped_special.append(path)
    def report(self, count: int = 0) -> ScanReport:
        return ScanReport(
            entries=count,
            skipped_mounts=tuple(self.skipped_mounts),
            skipped_special=tuple(self.skipped_special),
            errors=tuple(self.errors),
        )

"""Streaming file/directory restore executor with ACL handling."""

from __future__ import annotations

import contextlib
import errno
import hashlib
import os
import stat
import threading
import time
import uuid
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import blake3

from app.backup.acl import apply_acl, verify_acl
from app.crypto.file import iter_decrypt_stream
from app.database.index import EntryVersion, IndexStore, ViewEntry
from app.errors import (
    AuthRequiredError,
    BlockedError,
    ConflictError,
    IntegrityError,
    NotFoundError,
    OperationCancelled,
    RateLimitedError,
    ValidationError,
)

_DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW


def restore_target_parts(root: Path, target: str | Path) -> tuple[str, ...]:
    """Validate the Web target lexically; the executor opens it without following links."""
    target_path = Path(target)
    if (
        root.anchor != "/"
        or root == Path("/")
        or target_path.anchor != "/"
        or ".." in root.parts
        or ".." in target_path.parts
        or "\x00" in str(root)
        or "\x00" in str(target_path)
        or not target_path.is_relative_to(root)
        or target_path == root
    ):
        raise ValidationError(f"restore target must be an absolute subdirectory of {root}")
    return target_path.relative_to(root).parts


@dataclass(frozen=True, slots=True)
class RestoreReport:
    snapshot_id: str
    restored_files: int
    restored_directories: int
    restored_symlinks: int
    skipped: tuple[str, ...]
    failures: tuple[str, ...]


class RestoreExecutor:
    def __init__(
        self,
        *,
        index: IndexStore,
        storage: Any,
        repository_key: bytes | None,
        target_root: str | Path,
        trusted_root: str | Path | None = None,
        overwrite: bool = False,
        apply_owner: bool = False,
        root_mode: bool = False,
        cancel_event: threading.Event | None = None,
        pause_event: threading.Event | None = None,
        pause_callback: Callable[[bool], None] | None = None,
        progress_callback: Callable[[int, int, str], None] | None = None,
    ) -> None:
        self.index = index
        self.storage = storage
        self.repository_key = repository_key
        self.target_root = Path(target_root)
        self.trusted_root = Path(trusted_root) if trusted_root is not None else None
        self.overwrite = overwrite
        self.apply_owner = apply_owner
        self.root_mode = root_mode
        self.cancel_event = cancel_event
        self.pause_event = pause_event
        self.pause_callback = pause_callback
        self.progress_callback = progress_callback
        self._paused_reported = False
        self._downloader = getattr(storage, "downloader", None)

    # ------------------------------------------------------------------ public
    def restore(
        self, snapshot_id: str, *, prefix: bytes = b"/"
    ) -> RestoreReport:
        snapshot = self.index.get_snapshot(snapshot_id)
        if snapshot is None:
            raise NotFoundError(f"snapshot not found: {snapshot_id}")
        self._check_control()
        # The DB range scan is a byte prefix match, so enforce a component boundary.
        prefix = b"/" + b"/".join(_entry_parts(prefix))
        total_bytes = self._total_plaintext_bytes(snapshot_id, prefix)
        with self._open_target_root() as root_fd:
            return self._restore_tree(
                root_fd, snapshot_id, prefix, total_bytes=total_bytes
            )

    def _total_plaintext_bytes(self, snapshot_id: str, prefix: bytes) -> int:
        total = 0
        entries = self.index.view_entries(snapshot_id, prefix=prefix)
        with contextlib.closing(entries):
            for entry in entries:
                if entry.version.entry_type != "FILE" or not entry.version.content_id:
                    continue
                content = self.index.get_content(entry.version.content_id)
                if content is not None:
                    total += int(content.plaintext_size)
        return total

    def _report_progress(self, done: int, total: int, message: str) -> None:
        if self.progress_callback is not None:
            self.progress_callback(int(done), int(total), message)

    def _restore_tree(
        self,
        root_fd: int,
        snapshot_id: str,
        prefix: bytes,
        *,
        total_bytes: int = 0,
    ) -> RestoreReport:
        files = directories = symlinks = 0
        done_bytes = 0
        self._report_progress(0, total_bytes, "restoring")
        skipped: list[str] = []
        failures: list[str] = []
        directory_attrs: list[tuple[tuple[bytes, ...], EntryVersion, tuple[int, int]]] = []
        matched = False
        entries = self.index.view_entries(snapshot_id, prefix=prefix)
        cancelled = False
        with contextlib.closing(entries):
            for entry in entries:
                try:
                    self._check_control()
                except OperationCancelled:
                    cancelled = True
                    break
                relative = entry.path
                if prefix != b"/":
                    if relative.startswith(prefix + b"/"):
                        relative = relative[len(prefix):]
                    elif relative != prefix:
                        continue
                    elif entry.version.entry_type == "DIRECTORY":
                        relative = b"/"
                matched = True
                try:
                    parts = _entry_parts(relative)
                    if entry.version.entry_type == "DIRECTORY":
                        with _open_directories(root_fd, parts, create=True) as directory_fd:
                            identity = _inode(directory_fd)
                        directory_attrs.append((parts, entry.version, identity))
                    elif entry.version.entry_type in {"FILE", "SYMLINK"}:
                        if not parts:
                            raise ValidationError("non-directory entry at restore root")
                        with _open_directories(root_fd, parts[:-1], create=True) as parent_fd:
                            self._restore_leaf(entry, parent_fd, parts[-1], self.overwrite)
                        if entry.version.entry_type == "FILE":
                            files += 1
                        else:
                            symlinks += 1
                    else:
                        failures.append(f"{relative!r}: unsupported type")
                except ConflictError:
                    skipped.append(f"{relative!r}: target exists")
                except (OperationCancelled, BlockedError, AuthRequiredError, RateLimitedError):
                    raise
                except Exception as exc:  # noqa: BLE001 - per-path isolation
                    failures.append(f"{relative!r}: {type(exc).__name__}: {exc}")
                if entry.version.entry_type == "FILE" and entry.version.content_id:
                    content = self.index.get_content(entry.version.content_id)
                    if content is not None:
                        done_bytes += int(content.plaintext_size)
                self._report_progress(done_bytes, total_bytes, "restoring")
        if cancelled:
            raise OperationCancelled("restore cancelled")
        if not matched and prefix != b"/":
            raise NotFoundError("restore path is not present in this snapshot")
        for parts, version, identity in sorted(
            directory_attrs, key=lambda item: len(item[0]), reverse=True
        ):
            self._check_control()
            try:
                with _open_directories(root_fd, parts, create=False) as directory_fd:
                    if _inode(directory_fd) != identity:
                        raise ValidationError("restore directory changed before metadata application")
                    self._apply_attrs(directory_fd, version, is_dir=True)
                directories += 1
            except Exception as exc:  # noqa: BLE001
                path = b"/" + b"/".join(parts)
                failures.append(f"{path!r}: attributes: {type(exc).__name__}: {exc}")
        self._check_control()
        return RestoreReport(
            snapshot_id=snapshot_id,
            restored_files=files,
            restored_directories=directories,
            restored_symlinks=symlinks,
            skipped=tuple(skipped),
            failures=tuple(failures),
        )

    def restore_one(
        self,
        snapshot_id: str,
        relative_path: bytes,
        target: str | Path,
        *,
        overwrite: bool | None = None,
    ) -> None:
        entry = self.index.view_get(snapshot_id, relative_path)
        if entry is None:
            raise NotFoundError("file is not present in this snapshot")
        if entry.version.entry_type not in {"FILE", "SYMLINK"}:
            raise ValidationError("restore_one only supports files/symlinks")
        self._check_control()
        overwrite = self.overwrite if overwrite is None else overwrite
        target_path = Path(target).absolute()
        if self.trusted_root is None:
            base = Path("/")
            parts = _absolute_parts(target_path)
        else:
            base = self.trusted_root
            parts = restore_target_parts(base, target_path)
        if not parts:
            raise ValidationError("restore_one requires a file destination")
        with _open_absolute(base, create=False) as root_fd:
            with _open_directories(root_fd, parts[:-1], create=True) as parent_fd:
                self._restore_leaf(entry, parent_fd, parts[-1], overwrite)

    def iter_file_plaintext(
        self, snapshot_id: str, relative_path: bytes
    ) -> Iterator[bytes]:
        """Bounded-memory plaintext for browser download (no temp file)."""
        entry = self.index.view_get(snapshot_id, relative_path)
        if entry is None or entry.version.entry_type != "FILE":
            raise NotFoundError(
                "file is not present in this snapshot: "
                f"snapshot={snapshot_id!r}, path={relative_path!r}"
            )
        if entry.version.content_id is None:
            return iter(())
        yield from self._iter_plaintext(entry)

    # --------------------------------------------------------------- internals
    @contextlib.contextmanager
    def _open_target_root(self) -> Iterator[int]:
        if self.trusted_root is None:
            with _open_absolute(self.target_root.absolute(), create=True) as fd:
                yield fd
        else:
            parts = restore_target_parts(self.trusted_root, self.target_root)
            with _open_absolute(self.trusted_root, create=False) as root_fd:
                with _open_directories(root_fd, parts, create=True) as fd:
                    yield fd

    def _restore_leaf(
        self, entry: ViewEntry, parent_fd: int, name: str | bytes, overwrite: bool
    ) -> None:
        if not overwrite:
            try:
                os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
            except FileNotFoundError:
                pass
            else:
                raise ConflictError(
                    f"restore target already exists: {entry.path!r} "
                    f"(name={name!r})"
                )

        # Stage on the destination filesystem in a private directory, so the
        # staged inode cannot be swapped while validating it. Never open or
        # unlink the old destination as part of writing the new contents.
        with _staging_directory(parent_fd) as stage_fd:
            if entry.version.entry_type == "SYMLINK":
                os.symlink(entry.version.link_target or b"", "entry", dir_fd=stage_fd)
                self._apply_symlink_attrs(stage_fd, "entry", entry.version)
            else:
                fd = os.open(
                    "entry", os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                    0o600, dir_fd=stage_fd,
                )
                try:
                    self._restore_file(entry, fd)
                    self._apply_attrs(fd, entry.version, is_dir=False)
                    os.fsync(fd)
                finally:
                    os.close(fd)
            self._check_control()
            if overwrite:
                os.replace("entry", name, src_dir_fd=stage_fd, dst_dir_fd=parent_fd)
            else:
                try:
                    os.link(
                        "entry", name, src_dir_fd=stage_fd, dst_dir_fd=parent_fd,
                        follow_symlinks=False,
                    )
                except FileExistsError as exc:
                    raise ConflictError(
                        f"restore target already exists: {entry.path!r} "
                        f"(name={name!r})"
                    ) from exc

    def _restore_file(self, entry: ViewEntry, fd: int) -> None:
        version = entry.version
        if version.content_id is None:
            return
        if self.repository_key is None:
            raise ValidationError(
                "repository key is required to decrypt files: "
                f"path={entry.path!r}, content_id={version.content_id!r}"
            )
        content = self.index.get_content(version.content_id)
        if content is None:
            raise IntegrityError(
                f"content metadata missing: {version.content_id} "
                f"for path={entry.path!r}"
            )
        sha1 = hashlib.sha1(usedforsecurity=False)
        digest = blake3.blake3()
        written = 0
        for chunk in self._iter_plaintext(entry):
            self._check_control()
            _write_all(fd, chunk)
            sha1.update(chunk)
            digest.update(chunk)
            written += len(chunk)
        if (
            written != content.plaintext_size
            or sha1.hexdigest().upper() != content.plaintext_sha1.upper()
            or digest.hexdigest() != content.plaintext_blake3
        ):
            raise IntegrityError("restored plaintext fingerprint mismatch")

    def _check_control(self, *, allow_cancel: bool = True) -> None:
        if self.pause_event is not None and self.pause_event.is_set():
            if not self._paused_reported and self.pause_callback is not None:
                self.pause_callback(True)
            self._paused_reported = True
            while self.pause_event.is_set():
                if allow_cancel and self.cancel_event is not None and self.cancel_event.is_set():
                    raise OperationCancelled("restore cancelled")
                time.sleep(0.2)
            if self._paused_reported and self.pause_callback is not None:
                self.pause_callback(False)
            self._paused_reported = False
        if allow_cancel and self.cancel_event is not None and self.cancel_event.is_set():
            raise OperationCancelled("restore cancelled")

    def _iter_plaintext(self, entry: ViewEntry) -> Iterator[bytes]:
        version = entry.version
        content = self.index.get_content(version.content_id)
        if content is None:
            raise IntegrityError(
                f"content metadata missing: {version.content_id} "
                f"for path={entry.path!r}"
            )
        segments = self.index.segments_for_content(version.content_id)
        if not segments:
            raise IntegrityError("content has no ciphertext segments")
        if self.repository_key is None:
            raise ValidationError(
                "repository key is required to decrypt files: "
                f"path={entry.path!r}, content_id={version.content_id!r}"
            )
        for chunk in iter_decrypt_stream(
            self._iter_cipher(segments),
            self.repository_key,
            expected_size=content.plaintext_size,
        ):
            # Do not abort in the middle of an open SQLite read cursor; the
            # entry loop below observes cancellation after the file is closed.
            self._check_control(allow_cancel=False)
            yield chunk

    def _iter_cipher(self, segments: Iterable[Any]) -> Iterator[bytes]:
        for segment in segments:
            object_record = self.index.get_object(segment.object_id)
            if object_record is None or not object_record.remote_file_id:
                raise IntegrityError(f"object metadata missing: {segment.object_id}")
            yield from self._read_object_range(
                object_record, segment.object_offset, segment.segment_length
            )

    def _read_object_range(
        self, object_record, offset: int, length: int
    ) -> Iterator[bytes]:
        file_id = str(object_record.remote_file_id)
        pick_code = object_record.pick_code or None
        if self._downloader is not None:
            yield from self._downloader.iter_range(
                file_id,
                offset,
                length,
                pick_code=pick_code,
                expected_total_size=object_record.ciphertext_size,
                expected_sha1=object_record.ciphertext_sha1,
            )
            return
        blob = self.storage.download_bytes(
            file_id,
            expected_size=object_record.ciphertext_size,
            expected_sha1=object_record.ciphertext_sha1,
        )
        yield blob[offset : offset + length]

    def _apply_attrs(self, fd: int, version: EntryVersion, *, is_dir: bool) -> None:
        mode = 0o755 if self.root_mode else version.mode & 0o7777
        if self.apply_owner or self.root_mode:
            uid = 0 if self.root_mode else version.uid
            gid = 0 if self.root_mode else version.gid
            os.fchown(fd, uid, gid)
        os.fchmod(fd, mode)
        if version.mtime_ns is not None:
            os.utime(fd, ns=(version.mtime_ns, version.mtime_ns))
        apply_acl(
            fd, acl_type=version.acl_type, blob=version.acl_blob,
            is_dir=is_dir, root_mode=self.root_mode,
        )
        if not verify_acl(
            fd, acl_type=version.acl_type, blob=version.acl_blob,
            is_dir=is_dir, root_mode=self.root_mode,
        ):
            raise ValidationError(
                "ACL verification failed: "
                f"entry_version_id={version.entry_version_id!r}, "
                f"acl_type={version.acl_type!r}"
            )
        actual = stat.S_IMODE(os.fstat(fd).st_mode)
        if actual != mode:
            raise ValidationError(
                f"mode verification failed: expected {mode:o}, got {actual:o}"
            )

    def _apply_symlink_attrs(self, fd: int, name: str, version: EntryVersion) -> None:
        if self.apply_owner or self.root_mode:
            uid = 0 if self.root_mode else version.uid
            gid = 0 if self.root_mode else version.gid
            os.chown(name, uid, gid, dir_fd=fd, follow_symlinks=False)
        if version.mtime_ns is not None:
            os.utime(
                name, ns=(version.mtime_ns, version.mtime_ns),
                dir_fd=fd, follow_symlinks=False,
            )


def _entry_parts(path: bytes) -> tuple[bytes, ...]:
    parts = tuple(part for part in path.split(b"/") if part)
    if any(part in (b".", b"..") or b"\x00" in part for part in parts):
        raise ValidationError("invalid restore path component")
    return parts


def _absolute_parts(path: Path) -> tuple[str, ...]:
    if path.anchor != "/" or ".." in path.parts or "\x00" in str(path):
        raise ValidationError("invalid absolute restore path")
    return path.parts[1:]


def _inode(fd: int) -> tuple[int, int]:
    info = os.fstat(fd)
    return info.st_dev, info.st_ino


@contextlib.contextmanager
def _open_absolute(path: Path, *, create: bool) -> Iterator[int]:
    parts = _absolute_parts(path)
    fd = os.open("/", _DIRECTORY_FLAGS)
    try:
        with _open_directories(fd, parts, create=create) as target_fd:
            yield target_fd
    finally:
        os.close(fd)


@contextlib.contextmanager
def _open_directories(
    root_fd: int, parts: tuple[str, ...] | tuple[bytes, ...], *, create: bool
) -> Iterator[int]:
    fd = os.dup(root_fd)
    try:
        for part in parts:
            try:
                child = os.open(part, _DIRECTORY_FLAGS, dir_fd=fd)
            except FileNotFoundError:
                if not create:
                    raise
                try:
                    os.mkdir(part, mode=0o700, dir_fd=fd)
                except FileExistsError:
                    pass  # The open below still refuses symlinks and files.
                child = os.open(part, _DIRECTORY_FLAGS, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


@contextlib.contextmanager
def _staging_directory(parent_fd: int) -> Iterator[int]:
    name = f".nasb-restore-{uuid.uuid4().hex}"
    os.mkdir(name, mode=0o700, dir_fd=parent_fd)
    try:
        fd = os.open(name, _DIRECTORY_FLAGS, dir_fd=parent_fd)
        try:
            info = os.fstat(fd)
            if info.st_uid != os.geteuid() or info.st_mode & 0o077:
                raise ValidationError("restore staging directory is not private")
            try:
                yield fd
            finally:
                with contextlib.suppress(FileNotFoundError):
                    os.unlink("entry", dir_fd=fd)
        finally:
            os.close(fd)
    finally:
        with contextlib.suppress(FileNotFoundError):
            os.rmdir(name, dir_fd=parent_fd)


class RestoreContentReader:
    """Bounded-memory browser download adapter."""

    def __init__(self, executor_factory) -> None:
        self._factory = executor_factory

    def iter_plaintext(
        self, index: IndexStore, snapshot_id: str, relative_path: bytes
    ) -> Iterator[bytes]:
        executor = self._factory(index)
        entry = index.view_get(snapshot_id, relative_path)
        if entry is None or entry.version.entry_type != "FILE":
            raise NotFoundError(
                "file is not present in this snapshot: "
                f"snapshot={snapshot_id!r}, path={relative_path!r}"
            )
        if entry.version.content_id is None:
            return
        content = index.get_content(entry.version.content_id)
        if content is None:
            raise IntegrityError(
                "file content metadata is missing: "
                f"content_id={entry.version.content_id!r}, "
                f"path={relative_path!r}"
            )
        sha1 = hashlib.sha1(usedforsecurity=False)
        digest = blake3.blake3()
        total = 0
        pending: bytes | None = None
        for chunk in executor.iter_file_plaintext(snapshot_id, relative_path):
            if pending is not None:
                # Every earlier chunk has already been authenticated by AEAD;
                # hold the last chunk until the complete digest is checked.
                yield pending
            sha1.update(chunk)
            digest.update(chunk)
            total += len(chunk)
            pending = chunk
        if total != content.plaintext_size:
            raise IntegrityError(
                "browser download length mismatch: "
                f"snapshot={snapshot_id!r}, path={relative_path!r}, "
                f"expected={content.plaintext_size}, actual={total}"
            )
        if (
            sha1.hexdigest().upper() != content.plaintext_sha1.upper()
            or digest.hexdigest() != content.plaintext_blake3
        ):
            raise IntegrityError(
                "browser download digest mismatch: "
                f"snapshot={snapshot_id!r}, path={relative_path!r}, "
                f"expected_sha1={content.plaintext_sha1}, "
                f"expected_blake3={content.plaintext_blake3}"
            )
        if pending is not None:
            yield pending


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise OSError(errno.EIO, "short write to restore target")
        view = view[written:]

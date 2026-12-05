"""Streaming file/directory restore executor with ACL handling."""

from __future__ import annotations

import contextlib
import errno
import hashlib
import os
import stat
import threading
import time
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import blake3

from app.backup.acl import apply_acl, verify_acl
from app.crypto.file import iter_decrypt_stream
from app.database.index import EntryVersion, IndexStore, ViewEntry
from app.errors import (
    ConflictError,
    IntegrityError,
    NotFoundError,
    OperationCancelled,
    ValidationError,
)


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
        overwrite: bool = False,
        apply_owner: bool = False,
        root_mode: bool = False,
        cancel_event: threading.Event | None = None,
        pause_event: threading.Event | None = None,
    ) -> None:
        self.index = index
        self.storage = storage
        self.repository_key = repository_key
        self.target_root = Path(target_root)
        self.overwrite = overwrite
        self.apply_owner = apply_owner
        self.root_mode = root_mode
        self.cancel_event = cancel_event
        self.pause_event = pause_event
        self._downloader = getattr(storage, "downloader", None)

    # ------------------------------------------------------------------ public
    def restore(
        self, snapshot_id: str, *, prefix: bytes = b"/"
    ) -> RestoreReport:
        snapshot = self.index.get_snapshot(snapshot_id)
        if snapshot is None:
            raise NotFoundError(f"snapshot not found: {snapshot_id}")
        self.target_root.mkdir(parents=True, exist_ok=True)
        target_root = self.target_root.resolve()
        files = directories = symlinks = 0
        skipped: list[str] = []
        failures: list[str] = []
        directory_attrs: list[tuple[Path, EntryVersion]] = []
        for entry in self.index.view_entries(snapshot_id, prefix=prefix):
            self._check_control()
            relative = entry.path
            if prefix not in (b"/", b"") and relative.startswith(
                prefix.rstrip(b"/") + b"/"
            ):
                relative = b"/" + relative[len(prefix.rstrip(b"/") + b"/") :]
            try:
                target = self._safe_target(target_root, relative)
            except ValidationError as exc:
                failures.append(f"{relative!r}: {exc}")
                continue
            try:
                if entry.version.entry_type == "DIRECTORY":
                    target.mkdir(parents=True, exist_ok=True)
                    directories += 1
                    directory_attrs.append((target, entry.version))
                elif entry.version.entry_type == "SYMLINK":
                    if target.exists() or target.is_symlink():
                        if not self.overwrite:
                            skipped.append(f"{relative!r}: target exists")
                            continue
                        target.unlink()
                    target.parent.mkdir(parents=True, exist_ok=True)
                    os.symlink(
                        os.fsdecode(entry.version.link_target or b""),
                        os.fsdecode(target),
                    )
                    symlinks += 1
                    self._apply_attrs(target, entry.version, is_dir=False)
                elif entry.version.entry_type == "FILE":
                    if target.exists() or target.is_symlink():
                        if not self.overwrite:
                            skipped.append(f"{relative!r}: target exists")
                            continue
                        target.unlink()
                    target.parent.mkdir(parents=True, exist_ok=True)
                    self._restore_file(entry, target)
                    files += 1
                else:
                    failures.append(f"{relative!r}: unsupported type")
            except Exception as exc:  # noqa: BLE001 - per-path isolation
                failures.append(f"{relative!r}: {type(exc).__name__}: {exc}")
        for target, version in sorted(
            directory_attrs, key=lambda item: len(item[0].parts), reverse=True
        ):
            try:
                self._apply_attrs(target, version, is_dir=True)
            except Exception as exc:  # noqa: BLE001
                failures.append(f"{target}: attributes: {type(exc).__name__}: {exc}")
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
        target_path = Path(target)
        target_path.parent.mkdir(parents=True, exist_ok=True)
        if target_path.exists() or target_path.is_symlink():
            if not (self.overwrite if overwrite is None else overwrite):
                raise ConflictError("restore target already exists")
            target_path.unlink()
        if entry.version.entry_type == "SYMLINK":
            os.symlink(
                os.fsdecode(entry.version.link_target or b""),
                os.fsdecode(target_path),
            )
            self._apply_attrs(target_path, entry.version, is_dir=False)
            return
        if entry.version.entry_type != "FILE":
            raise ValidationError("restore_one only supports files/symlinks")
        self._restore_file(entry, target_path)

    def iter_file_plaintext(
        self, snapshot_id: str, relative_path: bytes
    ) -> Iterator[bytes]:
        """Bounded-memory plaintext for browser download (no temp file)."""
        entry = self.index.view_get(snapshot_id, relative_path)
        if entry is None or entry.version.entry_type != "FILE":
            raise NotFoundError("file is not present in this snapshot")
        if entry.version.content_id is None:
            return iter(())
        yield from self._iter_plaintext(entry)

    # --------------------------------------------------------------- internals
    def _restore_file(self, entry: ViewEntry, target: Path) -> None:
        version = entry.version
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
        fd = os.open(target, flags, 0o600)
        try:
            if version.content_id is not None:
                if self.repository_key is None:
                    raise ValidationError(
                        "repository key is required to decrypt files"
                    )
                content = self.index.get_content(version.content_id)
                if content is None:
                    raise IntegrityError(
                        f"content metadata missing: {version.content_id}"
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
            os.fsync(fd)
        except BaseException:
            with contextlib.suppress(OSError):
                os.close(fd)
            with contextlib.suppress(FileNotFoundError):
                target.unlink()
            raise
        else:
            os.close(fd)
        self._apply_attrs(target, version, is_dir=False)

    def _check_control(self) -> None:
        while self.pause_event is not None and self.pause_event.is_set():
            if self.cancel_event is not None and self.cancel_event.is_set():
                raise OperationCancelled("restore cancelled")
            time.sleep(0.2)
        if self.cancel_event is not None and self.cancel_event.is_set():
            raise OperationCancelled("restore cancelled")

    def _iter_plaintext(self, entry: ViewEntry) -> Iterator[bytes]:
        version = entry.version
        content = self.index.get_content(version.content_id)
        if content is None:
            raise IntegrityError(f"content metadata missing: {version.content_id}")
        segments = self.index.segments_for_content(version.content_id)
        if not segments:
            raise IntegrityError("content has no ciphertext segments")
        if self.repository_key is None:
            raise ValidationError("repository key is required to decrypt files")
        for chunk in iter_decrypt_stream(
            self._iter_cipher(segments),
            self.repository_key,
            expected_size=content.plaintext_size,
        ):
            self._check_control()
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

    def _apply_attrs(self, path: Path, version: EntryVersion, *, is_dir: bool) -> None:
        mode = 0o755 if self.root_mode else version.mode & 0o7777
        uid = 0 if self.root_mode else version.uid
        gid = 0 if self.root_mode else version.gid
        try:
            os.chmod(path, mode, follow_symlinks=False)
        except (NotImplementedError, OSError) as exc:
            if version.entry_type != "SYMLINK":
                raise ValidationError(f"chmod failed: {exc}") from exc
        if self.apply_owner or self.root_mode:
            try:
                os.chown(path, uid, gid, follow_symlinks=False)
            except (NotImplementedError, OSError) as exc:
                if version.entry_type != "SYMLINK":
                    raise ValidationError(f"chown failed: {exc}") from exc
        if version.mtime_ns is not None:
            with contextlib.suppress(OSError):
                os.utime(
                    path,
                    ns=(version.mtime_ns, version.mtime_ns),
                    follow_symlinks=False,
                )
        if version.entry_type != "SYMLINK":
            apply_acl(
                path,
                acl_type=version.acl_type,
                blob=version.acl_blob,
                is_dir=is_dir,
                root_mode=self.root_mode,
            )
            if not verify_acl(
                path,
                acl_type=version.acl_type,
                blob=version.acl_blob,
                is_dir=is_dir,
                root_mode=self.root_mode,
            ):
                raise ValidationError("ACL verification failed")
            actual = stat.S_IMODE(os.lstat(path).st_mode)
            if actual != mode:
                raise ValidationError(
                    f"mode verification failed: expected {mode:o}, got {actual:o}"
                )

    def _safe_target(self, root: Path, relative: bytes) -> Path:
        parts = [part for part in relative.split(b"/") if part]
        if any(part in (b".", b"..") for part in parts):
            raise ValidationError("path escapes restore root")
        target = root.joinpath(*(os.fsdecode(part) for part in parts))
        resolved = target.resolve(strict=False)
        if root != resolved and root not in resolved.parents:
            raise ValidationError("path escapes restore root")
        return target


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
            raise NotFoundError("file is not present in this snapshot")
        if entry.version.content_id is None:
            return
        content = index.get_content(entry.version.content_id)
        if content is None:
            raise IntegrityError("file content metadata is missing")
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
            raise IntegrityError("browser download length mismatch")
        if (
            sha1.hexdigest().upper() != content.plaintext_sha1.upper()
            or digest.hexdigest() != content.plaintext_blake3
        ):
            raise IntegrityError("browser download digest mismatch")
        if pending is not None:
            yield pending


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise OSError(errno.EIO, "short write to restore target")
        view = view[written:]

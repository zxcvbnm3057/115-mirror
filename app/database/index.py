"""Formal index data access: paths, snapshots, logical views and comparisons.

The formal index is a single-writer SQLite database.  Every write method accepts
an optional ``conn`` argument so that callers can run a whole operation inside a
:class:`app.database.manager.WriteQueue` callback (or an explicit
``Database.transaction()``) without nested transactions.  When ``conn`` is
``None`` the method opens its own short transaction.

Logical snapshot views are materialised as connection-local ``TEMP`` tables.
The caller must use the same connection for :meth:`IndexStore.materialize_view`,
the subsequent queries and :meth:`IndexStore.drop_view`; the convenience
generators in this module do that automatically.
"""

from __future__ import annotations

import functools
import logging
import re
import sqlite3
import threading
import time
import uuid
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from app.database.manager import Database
from app.database.schema import AclType, Op, SnapshotType
from app.errors import (
    ConflictError,
    NotFoundError,
    ValidationError,
)
from app.errors import (
    IntegrityError as AppIntegrityError,
)

logger = logging.getLogger(__name__)

#: SQLite's default maximum is high on modern builds, but staying well below it
#: keeps statements cache-friendly and avoids surprises on older builds.
MAX_SQL_VARIABLES = 900

# SQLite TEMP tables live on the shared connection; serialize logical-view
# materialization/drop so a Web browse request cannot drop a table while a
# restore worker is still reading it.
_VIEW_LOCK = threading.RLock()


def _serialized_view(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        with _VIEW_LOCK:
            return fn(*args, **kwargs)

    return wrapper


def _serialized_view_iter(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        with _VIEW_LOCK:
            yield from fn(*args, **kwargs)

    return wrapper


# ---------------------------------------------------------------------------
# Dataclasses
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class IndexMeta:
    repo_id: str
    schema_version: int
    generation: int
    commit_id: str | None = None
    source_dataset_guid: str | None = None
    baseline_snapshot_id: str | None = None


@dataclass(frozen=True, slots=True)
class SnapshotRecord:
    snapshot_id: str
    commit_order: int
    source_snapshot_guid: str
    source_created_at_ns: int
    parent_snapshot_id: str | None
    snapshot_type: str
    manifest_root_object_id: str | None = None


@dataclass(frozen=True, slots=True)
class EntryVersion:
    entry_version_id: str
    path_id: int
    entry_type: str
    content_id: str | None = None
    link_target: bytes | None = None
    mode: int = 0
    uid: int = 0
    gid: int = 0
    acl_type: str = AclType.NONE
    acl_blob: bytes | None = None
    birthtime_ns: int | None = None
    mtime_ns: int | None = None
    ctime_ns: int | None = None
    inode: int | None = None
    nlink: int | None = None


@dataclass(frozen=True, slots=True)
class SnapshotEntryRow:
    snapshot_id: str
    path_id: int
    op: str
    entry_version_id: str | None = None


@dataclass(frozen=True, slots=True)
class FileContent:
    content_id: str
    plaintext_size: int
    plaintext_sha1: str
    plaintext_blake3: str
    encrypted_size: int
    crypto_format_version: int
    encrypted_header: bytes | None = None


@dataclass(frozen=True, slots=True)
class ContentSegment:
    content_id: str
    segment_no: int
    object_id: str
    file_cipher_offset: int
    object_offset: int
    segment_length: int


@dataclass(frozen=True, slots=True)
class ObjectRecord:
    object_id: str
    object_kind: str
    layout_version: int
    remote_parent_id: str | None = None
    remote_file_id: str | None = None
    remote_name: str | None = None
    pick_code: str | None = None
    ciphertext_size: int = 0
    ciphertext_sha1: str = ""
    verified_at_ns: int | None = None
    ciphertext_sha256: str = ""


class DiffClass(StrEnum):
    ADDED = "ADDED"
    REMOVED = "REMOVED"
    TYPE_CHANGED = "TYPE_CHANGED"
    CONTENT_CHANGED = "CONTENT_CHANGED"
    PROPS_CHANGED = "PROPS_CHANGED"
    UNCHANGED = "UNCHANGED"


DIFF_CLASSES: tuple[str, ...] = tuple(item.value for item in DiffClass)


@dataclass(frozen=True, slots=True)
class DiffItem:
    path_id: int
    path: bytes
    classification: str
    left: EntryVersion | None = None
    right: EntryVersion | None = None


@dataclass(frozen=True, slots=True)
class SnapshotDiffResult:
    left_snapshot_id: str
    right_snapshot_id: str
    items: tuple[DiffItem, ...]
    counts: Mapping[str, int]
    total: int


@dataclass(frozen=True, slots=True)
class IndexStats:
    snapshot_count: int
    path_count: int
    entry_version_count: int
    object_count: int
    object_bytes: int
    current_file_count: int


@dataclass(frozen=True, slots=True)
class ViewEntry:
    path: bytes
    version: EntryVersion


# ---------------------------------------------------------------------------
# Path helpers
# ---------------------------------------------------------------------------


def normalize_relative_path(raw: bytes) -> bytes:
    """Return the canonical byte form of an absolute-like relative path.

    Rules: a single leading ``/``; ``//`` and ``.`` segments collapse; ``..``
    pops a segment but can never escape the root; one trailing slash is removed
    (except for the root).  All other bytes, including non-UTF-8 sequences, are
    preserved exactly as requested by requirement 7.2/7.4.
    """

    if isinstance(raw, str):
        raise ValidationError("relative paths must be bytes, not str")
    try:
        data = bytes(raw)
    except (TypeError, ValueError) as exc:
        raise ValidationError("relative path must be a bytes-like object") from exc
    if b"\x00" in data:
        raise ValidationError("relative path must not contain NUL bytes")
    if not data.startswith(b"/"):
        raise ValidationError("relative path must start with '/'")
    parts: list[bytes] = []
    for part in data.split(b"/"):
        if part in (b"", b"."):
            continue
        if part == b"..":
            if parts:
                parts.pop()
            # ``..`` at the root stays at the root (cannot escape).
            continue
        parts.append(part)
    return b"/" + b"/".join(parts) if parts else b"/"


def _prefix_upper(prefix: bytes) -> bytes | None:
    """Smallest byte string greater than every string starting with *prefix*."""

    data = bytearray(prefix)
    while data:
        if data[-1] < 0xFF:
            data[-1] += 1
            return bytes(data)
        data.pop()
    return None


def prefix_bounds(prefix: bytes) -> tuple[bytes, bytes | None]:
    """Return ``(lower_inclusive, upper_exclusive)`` for a BLOB prefix scan.

    The empty prefix and ``b'/'`` cover every absolute path.  For ``b'/a/'`` the
    upper bound is ``b'/a0'``; arbitrary trailing ``0xFF`` bytes are handled by
    carrying into the preceding byte.
    """

    data = bytes(prefix)
    if data in (b"", b"/"):
        return (b"/", None)
    return (data, _prefix_upper(data))


# A private alias kept for readability inside this module and for callers that
# used the working name from the design notes.
_prefix_bounds = prefix_bounds


def _chunks(values: Sequence[Any], size: int) -> Iterator[Sequence[Any]]:
    for start in range(0, len(values), size):
        yield values[start : start + size]


def _quote_identifier(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


# ---------------------------------------------------------------------------
# Row helpers
# ---------------------------------------------------------------------------


def _index_meta(row: sqlite3.Row) -> IndexMeta:
    return IndexMeta(
        repo_id=str(row["repo_id"]),
        schema_version=int(row["schema_version"]),
        generation=int(row["generation"]),
        commit_id=row["commit_id"],
        source_dataset_guid=row["source_dataset_guid"],
        baseline_snapshot_id=row["baseline_snapshot_id"],
    )


def _snapshot_record(row: sqlite3.Row) -> SnapshotRecord:
    return SnapshotRecord(
        snapshot_id=str(row["snapshot_id"]),
        commit_order=int(row["commit_order"]),
        source_snapshot_guid=str(row["source_snapshot_guid"]),
        source_created_at_ns=int(row["source_created_at_ns"]),
        parent_snapshot_id=row["parent_snapshot_id"],
        snapshot_type=str(row["snapshot_type"]),
        manifest_root_object_id=row["manifest_root_object_id"],
    )


def _entry_version(row: sqlite3.Row) -> EntryVersion:
    return EntryVersion(
        entry_version_id=str(row["entry_version_id"]),
        path_id=int(row["path_id"]),
        entry_type=str(row["entry_type"]),
        content_id=row["content_id"],
        link_target=row["link_target"],
        mode=int(row["mode"]),
        uid=int(row["uid"]),
        gid=int(row["gid"]),
        acl_type=str(row["acl_type"]),
        acl_blob=row["acl_blob"],
        birthtime_ns=row["birthtime_ns"],
        mtime_ns=row["mtime_ns"],
        ctime_ns=row["ctime_ns"],
        inode=row["inode"],
        nlink=row["nlink"],
    )


def _file_content(row: sqlite3.Row) -> FileContent:
    return FileContent(
        content_id=str(row["content_id"]),
        plaintext_size=int(row["plaintext_size"]),
        plaintext_sha1=str(row["plaintext_sha1"]),
        plaintext_blake3=str(row["plaintext_blake3"]),
        encrypted_size=int(row["encrypted_size"]),
        crypto_format_version=int(row["crypto_format_version"]),
        encrypted_header=row["encrypted_header"],
    )


def _content_segment(row: sqlite3.Row) -> ContentSegment:
    return ContentSegment(
        content_id=str(row["content_id"]),
        segment_no=int(row["segment_no"]),
        object_id=str(row["object_id"]),
        file_cipher_offset=int(row["file_cipher_offset"]),
        object_offset=int(row["object_offset"]),
        segment_length=int(row["segment_length"]),
    )


def _object_record(row: sqlite3.Row) -> ObjectRecord:
    return ObjectRecord(
        object_id=str(row["object_id"]),
        object_kind=str(row["object_kind"]),
        layout_version=int(row["layout_version"]),
        remote_parent_id=row["remote_parent_id"],
        remote_file_id=row["remote_file_id"],
        remote_name=row["remote_name"],
        pick_code=row["pick_code"],
        ciphertext_size=int(row["ciphertext_size"]),
        ciphertext_sha1=str(row["ciphertext_sha1"]),
        ciphertext_sha256=str(row["ciphertext_sha256"]),
        verified_at_ns=row["verified_at_ns"],
    )


_ENTRY_VERSION_COLUMNS = (
    "entry_version_id",
    "path_id",
    "entry_type",
    "content_id",
    "link_target",
    "mode",
    "uid",
    "gid",
    "acl_type",
    "acl_blob",
    "birthtime_ns",
    "mtime_ns",
    "ctime_ns",
    "inode",
    "nlink",
)

_ENTRY_VERSION_SQL_COLUMNS = ", ".join(_ENTRY_VERSION_COLUMNS)


# ---------------------------------------------------------------------------
# Index store
# ---------------------------------------------------------------------------


class IndexStore:
    """Data access object for one repository's formal index."""

    def __init__(self, database: Database, repo_id: str) -> None:
        if not isinstance(repo_id, str) or not repo_id.strip():
            raise ValidationError("repo_id must be a non-empty string")
        self.db = database
        self.repo_id = repo_id

    # -- plumbing ------------------------------------------------------
    @contextmanager
    def _write_conn(
        self, conn: sqlite3.Connection | None
    ) -> Iterator[sqlite3.Connection]:
        if conn is not None:
            yield conn
        else:
            with self.db.transaction() as opened:
                yield opened

    def _conn(self, conn: sqlite3.Connection | None) -> sqlite3.Connection:
        return conn if conn is not None else self.db.connection

    # -- metadata ------------------------------------------------------
    def meta(self, *, conn: sqlite3.Connection | None = None) -> IndexMeta:
        row = self._conn(conn).execute(
            "SELECT repo_id, schema_version, generation, commit_id, "
            "source_dataset_guid, baseline_snapshot_id FROM index_meta "
            "WHERE repo_id = ?",
            (self.repo_id,),
        ).fetchone()
        if row is None:
            raise NotFoundError(
                f"index metadata not initialised for repository {self.repo_id!r}"
            )
        return _index_meta(row)

    def initialize(
        self,
        *,
        generation: int = 0,
        commit_id: str | None = None,
        source_dataset_guid: str | None = None,
        baseline_snapshot_id: str | None = None,
        conn: sqlite3.Connection | None = None,
    ) -> IndexMeta:
        self.db.initialize_index(
            repo_id=self.repo_id,
            generation=generation,
            commit_id=commit_id,
            source_dataset_guid=source_dataset_guid,
            baseline_snapshot_id=baseline_snapshot_id,
            conn=conn,
        )
        return self.meta(conn=conn)

    def update_meta(
        self,
        *,
        conn: sqlite3.Connection | None = None,
        **fields: Any,
    ) -> IndexMeta:
        allowed = {
            "generation",
            "commit_id",
            "source_dataset_guid",
            "baseline_snapshot_id",
            "schema_version",
        }
        unknown = set(fields) - allowed
        if unknown:
            raise ValidationError(f"unknown index_meta fields: {sorted(unknown)}")
        if not fields:
            return self.meta(conn=conn)
        assignments = ", ".join(f'"{name}" = ?' for name in fields)
        values = [fields[name] for name in fields]
        with self._write_conn(conn) as c:
            cursor = c.execute(
                f"UPDATE index_meta SET {assignments} WHERE repo_id = ?",
                (*values, self.repo_id),
            )
            if cursor.rowcount == 0:
                raise NotFoundError(
                    f"index metadata not initialised for repository "
                    f"{self.repo_id!r}"
                )
        return self.meta(conn=conn)

    # -- paths ---------------------------------------------------------
    def _resolve_paths(
        self, conn: sqlite3.Connection, raw_paths: Iterable[bytes]
    ) -> dict[bytes, int]:
        normalized = [normalize_relative_path(raw) for raw in raw_paths]
        unique = list(dict.fromkeys(normalized))
        if not unique:
            return {}
        result: dict[bytes, int] = {}
        for chunk in _chunks(unique, MAX_SQL_VARIABLES):
            result.update(self._select_path_ids(conn, chunk))
        missing = [path for path in unique if path not in result]
        if missing:
            conn.executemany(
                "INSERT OR IGNORE INTO paths(relative_path) VALUES(?)",
                [(path,) for path in missing],
            )
            for chunk in _chunks(missing, MAX_SQL_VARIABLES):
                result.update(self._select_path_ids(conn, chunk))
            unresolved = [path for path in missing if path not in result]
            if unresolved:
                raise AppIntegrityError(
                    "failed to resolve path IDs",
                    details={"paths": [path.hex() for path in unresolved[:10]]},
                )
        return result

    @staticmethod
    def _select_path_ids(
        conn: sqlite3.Connection, paths: Sequence[bytes]
    ) -> dict[bytes, int]:
        placeholders = ",".join("?" for _ in paths)
        rows = conn.execute(
            "SELECT path_id, relative_path FROM paths "
            f"WHERE relative_path IN ({placeholders})",
            paths,
        ).fetchall()
        return {
            bytes(row["relative_path"]): int(row["path_id"]) for row in rows
        }

    def get_or_create_path(
        self, relative_path: bytes, *, conn: sqlite3.Connection | None = None
    ) -> int:
        path = normalize_relative_path(relative_path)
        with self._write_conn(conn) as c:
            mapping = self._resolve_paths(c, [path])
        return mapping[path]

    def get_or_create_paths(
        self,
        paths: Iterable[bytes],
        *,
        conn: sqlite3.Connection | None = None,
    ) -> dict[bytes, int]:
        with self._write_conn(conn) as c:
            return self._resolve_paths(c, paths)

    def path_id(
        self, relative_path: bytes, *, conn: sqlite3.Connection | None = None
    ) -> int | None:
        path = normalize_relative_path(relative_path)
        row = self._conn(conn).execute(
            "SELECT path_id FROM paths WHERE relative_path = ?", (path,)
        ).fetchone()
        return int(row[0]) if row is not None else None

    def path_bytes(
        self, path_id: int, *, conn: sqlite3.Connection | None = None
    ) -> bytes | None:
        row = self._conn(conn).execute(
            "SELECT relative_path FROM paths WHERE path_id = ?", (int(path_id),)
        ).fetchone()
        return bytes(row[0]) if row is not None else None

    # -- entry versions -------------------------------------------------
    def insert_entry_versions(
        self,
        versions: Iterable[EntryVersion],
        *,
        batch_size: int = 1000,
        conn: sqlite3.Connection | None = None,
    ) -> int:
        if batch_size <= 0:
            raise ValidationError("batch_size must be positive")
        placeholders = ",".join("?" for _ in _ENTRY_VERSION_COLUMNS)
        sql = f"INSERT INTO entry_versions({_ENTRY_VERSION_SQL_COLUMNS}) VALUES({placeholders})"
        inserted = 0
        with self._write_conn(conn) as c:
            batch: list[tuple[Any, ...]] = []

            def flush() -> None:
                nonlocal inserted
                if batch:
                    c.executemany(sql, batch)
                    inserted += len(batch)
                    batch.clear()

            for version in versions:
                batch.append(
                    (
                        version.entry_version_id,
                        int(version.path_id),
                        str(version.entry_type),
                        version.content_id,
                        version.link_target,
                        int(version.mode),
                        int(version.uid),
                        int(version.gid),
                        str(version.acl_type),
                        version.acl_blob,
                        version.birthtime_ns,
                        version.mtime_ns,
                        version.ctime_ns,
                        version.inode,
                        version.nlink,
                    )
                )
                if len(batch) >= batch_size:
                    flush()
            flush()
        return inserted

    def get_entry_version(
        self,
        entry_version_id: str,
        *,
        conn: sqlite3.Connection | None = None,
    ) -> EntryVersion | None:
        row = self._conn(conn).execute(
            f"SELECT {_ENTRY_VERSION_SQL_COLUMNS} FROM entry_versions "
            "WHERE entry_version_id = ?",
            (entry_version_id,),
        ).fetchone()
        return _entry_version(row) if row is not None else None

    def entry_versions_for_path_history(
        self, relative_path: bytes, *, conn: sqlite3.Connection | None = None
    ) -> list[EntryVersion]:
        path = normalize_relative_path(relative_path)
        rows = self._conn(conn).execute(
            f"SELECT {', '.join('ev.' + col for col in _ENTRY_VERSION_COLUMNS)} "
            "FROM entry_versions ev JOIN paths p ON p.path_id = ev.path_id "
            "WHERE p.relative_path = ? ORDER BY ev.rowid",
            (path,),
        ).fetchall()
        return [_entry_version(row) for row in rows]

    # -- file contents / segments --------------------------------------
    def upsert_file_contents(
        self,
        items: Iterable[FileContent],
        *,
        batch_size: int = 1000,
        conn: sqlite3.Connection | None = None,
    ) -> int:
        if batch_size <= 0:
            raise ValidationError("batch_size must be positive")
        sql = """
            INSERT INTO file_contents(
                content_id, plaintext_size, plaintext_sha1, plaintext_blake3,
                encrypted_size, crypto_format_version, encrypted_header
            ) VALUES(?,?,?,?,?,?,?)
            ON CONFLICT(content_id) DO UPDATE SET
                plaintext_size = excluded.plaintext_size,
                plaintext_sha1 = excluded.plaintext_sha1,
                plaintext_blake3 = excluded.plaintext_blake3,
                encrypted_size = excluded.encrypted_size,
                crypto_format_version = excluded.crypto_format_version,
                encrypted_header = excluded.encrypted_header
        """
        upserted = 0
        with self._write_conn(conn) as c:
            batch: list[tuple[Any, ...]] = []

            def flush() -> None:
                nonlocal upserted
                if batch:
                    c.executemany(sql, batch)
                    upserted += len(batch)
                    batch.clear()

            for item in items:
                batch.append(
                    (
                        item.content_id,
                        int(item.plaintext_size),
                        item.plaintext_sha1,
                        item.plaintext_blake3,
                        int(item.encrypted_size),
                        int(item.crypto_format_version),
                        item.encrypted_header,
                    )
                )
                if len(batch) >= batch_size:
                    flush()
            flush()
        return upserted

    def ensure_content_identity_index(self) -> None:
        """Create the resume lookup index on an existing candidate database."""
        with self._write_conn(None) as c:
            c.execute(
                "CREATE INDEX IF NOT EXISTS idx_file_contents_identity "
                "ON file_contents(plaintext_size, plaintext_sha1, plaintext_blake3)"
            )

    def find_content_by_identity(
        self,
        plaintext_size: int,
        plaintext_sha1: str,
        plaintext_blake3: str,
        *,
        conn: sqlite3.Connection | None = None,
    ) -> FileContent | None:
        row = self._conn(conn).execute(
            "SELECT content_id, plaintext_size, plaintext_sha1, plaintext_blake3, "
            "encrypted_size, crypto_format_version, encrypted_header "
            "FROM file_contents WHERE plaintext_size = ? "
            "AND plaintext_sha1 = ? AND plaintext_blake3 = ? "
            "ORDER BY rowid DESC LIMIT 1",
            (int(plaintext_size), plaintext_sha1, plaintext_blake3),
        ).fetchone()
        return _file_content(row) if row is not None else None

    def get_content(
        self, content_id: str, *, conn: sqlite3.Connection | None = None
    ) -> FileContent | None:
        row = self._conn(conn).execute(
            "SELECT content_id, plaintext_size, plaintext_sha1, plaintext_blake3, "
            "encrypted_size, crypto_format_version, encrypted_header "
            "FROM file_contents WHERE content_id = ?",
            (content_id,),
        ).fetchone()
        return _file_content(row) if row is not None else None

    def insert_content_segments(
        self,
        items: Iterable[ContentSegment],
        *,
        batch_size: int = 1000,
        conn: sqlite3.Connection | None = None,
    ) -> int:
        if batch_size <= 0:
            raise ValidationError("batch_size must be positive")
        sql = """
            INSERT INTO content_segments(
                content_id, segment_no, object_id, file_cipher_offset,
                object_offset, segment_length
            ) VALUES(?,?,?,?,?,?)
            ON CONFLICT(content_id, segment_no) DO UPDATE SET
                object_id = excluded.object_id,
                file_cipher_offset = excluded.file_cipher_offset,
                object_offset = excluded.object_offset,
                segment_length = excluded.segment_length
        """
        inserted = 0
        with self._write_conn(conn) as c:
            batch: list[tuple[Any, ...]] = []

            def flush() -> None:
                nonlocal inserted
                if batch:
                    c.executemany(sql, batch)
                    inserted += len(batch)
                    batch.clear()

            for item in items:
                if item.segment_length <= 0:
                    raise ValidationError("segment_length must be positive")
                batch.append(
                    (
                        item.content_id,
                        int(item.segment_no),
                        item.object_id,
                        int(item.file_cipher_offset),
                        int(item.object_offset),
                        int(item.segment_length),
                    )
                )
                if len(batch) >= batch_size:
                    flush()
            flush()
        return inserted

    def segments_for_content(
        self, content_id: str, *, conn: sqlite3.Connection | None = None
    ) -> list[ContentSegment]:
        rows = self._conn(conn).execute(
            "SELECT content_id, segment_no, object_id, file_cipher_offset, "
            "object_offset, segment_length FROM content_segments "
            "WHERE content_id = ? ORDER BY segment_no",
            (content_id,),
        ).fetchall()
        return [_content_segment(row) for row in rows]

    # ``content_location`` is the ordered extent map a downloader needs; it is
    # intentionally the same shape as ``segments_for_content``.
    def content_location(
        self, content_id: str, *, conn: sqlite3.Connection | None = None
    ) -> list[ContentSegment]:
        return self.segments_for_content(content_id, conn=conn)

    # -- objects -------------------------------------------------------
    def upsert_objects(
        self,
        items: Iterable[ObjectRecord],
        *,
        batch_size: int = 1000,
        conn: sqlite3.Connection | None = None,
    ) -> int:
        if batch_size <= 0:
            raise ValidationError("batch_size must be positive")
        sql = """
            INSERT INTO objects(
                object_id, object_kind, layout_version, remote_parent_id,
                remote_file_id, remote_name, pick_code, ciphertext_size,
                ciphertext_sha1, verified_at_ns, ciphertext_sha256
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(object_id) DO UPDATE SET
                object_kind = excluded.object_kind,
                layout_version = excluded.layout_version,
                remote_parent_id = excluded.remote_parent_id,
                remote_file_id = excluded.remote_file_id,
                remote_name = excluded.remote_name,
                pick_code = excluded.pick_code,
                ciphertext_size = excluded.ciphertext_size,
                ciphertext_sha1 = excluded.ciphertext_sha1,
                ciphertext_sha256 = excluded.ciphertext_sha256,
                verified_at_ns = excluded.verified_at_ns
        """
        upserted = 0
        with self._write_conn(conn) as c:
            batch: list[tuple[Any, ...]] = []

            def flush() -> None:
                nonlocal upserted
                if batch:
                    c.executemany(sql, batch)
                    upserted += len(batch)
                    batch.clear()

            for item in items:
                batch.append(
                    (
                        item.object_id,
                        str(item.object_kind),
                        int(item.layout_version),
                        item.remote_parent_id,
                        item.remote_file_id,
                        item.remote_name,
                        item.pick_code,
                        int(item.ciphertext_size),
                        item.ciphertext_sha1,
                        item.verified_at_ns,
                        item.ciphertext_sha256,
                    )
                )
                if len(batch) >= batch_size:
                    flush()
            flush()
        return upserted

    def delete_object(
        self, object_id: str, *, conn: sqlite3.Connection | None = None
    ) -> bool:
        """Remove a GC-confirmed object row unless a segment still references it."""
        with self._write_conn(conn) as c:
            referenced = c.execute(
                "SELECT 1 FROM content_segments WHERE object_id = ? LIMIT 1",
                (object_id,),
            ).fetchone()
            if referenced is not None:
                return False
            cursor = c.execute("DELETE FROM objects WHERE object_id = ?", (object_id,))
            return cursor.rowcount > 0

    def get_object(
        self, object_id: str, *, conn: sqlite3.Connection | None = None
    ) -> ObjectRecord | None:
        row = self._conn(conn).execute(
            "SELECT object_id, object_kind, layout_version, remote_parent_id, "
            "remote_file_id, remote_name, pick_code, ciphertext_size, "
            "ciphertext_sha1, verified_at_ns, ciphertext_sha256 FROM objects WHERE object_id = ?",
            (object_id,),
        ).fetchone()
        return _object_record(row) if row is not None else None

    def object_by_remote_file_id(
        self, remote_file_id: str, *, conn: sqlite3.Connection | None = None
    ) -> ObjectRecord | None:
        row = self._conn(conn).execute(
            "SELECT object_id, object_kind, layout_version, remote_parent_id, "
            "remote_file_id, remote_name, pick_code, ciphertext_size, "
            "ciphertext_sha1, verified_at_ns, ciphertext_sha256 FROM objects "
            "WHERE remote_file_id = ? ORDER BY object_id LIMIT 1",
            (remote_file_id,),
        ).fetchone()
        return _object_record(row) if row is not None else None

    def list_objects(
        self,
        after_id: str | None = None,
        limit: int = 1000,
        *,
        conn: sqlite3.Connection | None = None,
    ) -> list[ObjectRecord]:
        if limit <= 0:
            return []
        sql = (
            "SELECT object_id, object_kind, layout_version, remote_parent_id, "
            "remote_file_id, remote_name, pick_code, ciphertext_size, "
            "ciphertext_sha1, verified_at_ns, ciphertext_sha256 FROM objects"
        )
        params: list[Any] = []
        if after_id is not None:
            sql += " WHERE object_id > ?"
            params.append(after_id)
        sql += " ORDER BY object_id LIMIT ?"
        params.append(int(limit))
        rows = self._conn(conn).execute(sql, params).fetchall()
        return [_object_record(row) for row in rows]

    def count_objects(self, *, conn: sqlite3.Connection | None = None) -> int:
        row = self._conn(conn).execute("SELECT COUNT(*) FROM objects").fetchone()
        return int(row[0]) if row is not None else 0

    def sum_object_bytes(self, *, conn: sqlite3.Connection | None = None) -> int:
        row = self._conn(conn).execute(
            "SELECT COALESCE(SUM(ciphertext_size), 0) FROM objects"
        ).fetchone()
        return int(row[0]) if row is not None else 0

    # -- snapshots -----------------------------------------------------
    def insert_snapshot(
        self,
        record: SnapshotRecord,
        entries: Iterable[tuple[bytes, str, str | None]],
        *,
        batch_size: int = 1000,
        conn: sqlite3.Connection | None = None,
    ) -> int:
        """Insert a snapshot and its deltas atomically.

        ``entries`` items are ``(relative_path, op, entry_version_id)``.  Paths
        are normalised and resolved in bulk (``INSERT OR IGNORE`` + one SELECT
        per chunk); neither paths nor deltas are inserted row by row in Python.
        """

        if batch_size <= 0:
            raise ValidationError("batch_size must be positive")
        if str(record.snapshot_type) not in (
            SnapshotType.BASE,
            SnapshotType.INCREMENTAL,
        ):
            raise ValidationError(
                f"invalid snapshot type: {record.snapshot_type!r}"
            )
        inserted = 0
        with self._write_conn(conn) as c:
            try:
                c.execute(
                    "INSERT INTO snapshots(snapshot_id, commit_order, "
                    "source_snapshot_guid, source_created_at_ns, "
                    "parent_snapshot_id, snapshot_type, manifest_root_object_id) "
                    "VALUES(?,?,?,?,?,?,?)",
                    (
                        record.snapshot_id,
                        int(record.commit_order),
                        record.source_snapshot_guid,
                        int(record.source_created_at_ns),
                        record.parent_snapshot_id,
                        str(record.snapshot_type),
                        record.manifest_root_object_id,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise ConflictError(
                    f"snapshot already exists or violates the snapshot chain: "
                    f"{record.snapshot_id}",
                    details={"snapshot_id": record.snapshot_id},
                ) from exc

            batch: list[tuple[bytes, str, str | None]] = []

            def flush() -> None:
                nonlocal inserted
                if not batch:
                    return
                path_map = self._resolve_paths(c, [item[0] for item in batch])
                upserts = [
                    (path_map[path], entry_version_id)
                    for path, op, entry_version_id in batch
                    if op == Op.UPSERT
                ]
                self._validate_entry_version_paths(c, upserts)
                rows = [
                    (record.snapshot_id, path_map[path], op, entry_version_id)
                    for path, op, entry_version_id in batch
                ]
                try:
                    c.executemany(
                        "INSERT INTO snapshot_entries("
                        "snapshot_id, path_id, op, entry_version_id"
                        ") VALUES(?,?,?,?)",
                        rows,
                    )
                except sqlite3.IntegrityError as exc:
                    raise ConflictError(
                        f"conflicting snapshot entries for {record.snapshot_id}",
                        details={"snapshot_id": record.snapshot_id},
                    ) from exc
                inserted += len(rows)
                batch.clear()

            for raw_path, op, entry_version_id in entries:
                op_value = str(op)
                if op_value not in (Op.UPSERT, Op.DELETE):
                    raise ValidationError(f"invalid snapshot entry op: {op!r}")
                if op_value == Op.DELETE:
                    if entry_version_id is not None:
                        raise ValidationError(
                            "DELETE snapshot entries must not reference an "
                            "entry version"
                        )
                elif not entry_version_id:
                    raise ValidationError(
                        "UPSERT snapshot entries must reference an entry version"
                    )
                batch.append(
                    (
                        normalize_relative_path(raw_path),
                        op_value,
                        entry_version_id,
                    )
                )
                if len(batch) >= batch_size:
                    flush()
            flush()
        return inserted

    def _validate_entry_version_paths(
        self,
        conn: sqlite3.Connection,
        pairs: Sequence[tuple[int, str]],
    ) -> None:
        if not pairs:
            return
        ids = list(dict.fromkeys(entry_version_id for _, entry_version_id in pairs))
        actual: dict[str, int] = {}
        for chunk in _chunks(ids, MAX_SQL_VARIABLES):
            placeholders = ",".join("?" for _ in chunk)
            rows = conn.execute(
                "SELECT entry_version_id, path_id FROM entry_versions "
                f"WHERE entry_version_id IN ({placeholders})",
                chunk,
            ).fetchall()
            for row in rows:
                actual[str(row["entry_version_id"])] = int(row["path_id"])
        for path_id, entry_version_id in pairs:
            found = actual.get(entry_version_id)
            if found is None:
                raise AppIntegrityError(
                    f"unknown entry version: {entry_version_id}",
                    details={"entry_version_id": entry_version_id},
                )
            if found != path_id:
                raise AppIntegrityError(
                    "entry version path does not match snapshot entry path",
                    details={
                        "entry_version_id": entry_version_id,
                        "expected_path_id": path_id,
                        "actual_path_id": found,
                    },
                )

    def list_snapshots(
        self, *, conn: sqlite3.Connection | None = None
    ) -> list[SnapshotRecord]:
        rows = self._conn(conn).execute(
            "SELECT snapshot_id, commit_order, source_snapshot_guid, "
            "source_created_at_ns, parent_snapshot_id, snapshot_type, "
            "manifest_root_object_id FROM snapshots ORDER BY commit_order"
        ).fetchall()
        return [_snapshot_record(row) for row in rows]

    def get_snapshot(
        self, snapshot_id: str, *, conn: sqlite3.Connection | None = None
    ) -> SnapshotRecord | None:
        row = self._conn(conn).execute(
            "SELECT snapshot_id, commit_order, source_snapshot_guid, "
            "source_created_at_ns, parent_snapshot_id, snapshot_type, "
            "manifest_root_object_id FROM snapshots WHERE snapshot_id = ?",
            (snapshot_id,),
        ).fetchone()
        return _snapshot_record(row) if row is not None else None

    def latest_snapshot(
        self, *, conn: sqlite3.Connection | None = None
    ) -> SnapshotRecord | None:
        row = self._conn(conn).execute(
            "SELECT snapshot_id, commit_order, source_snapshot_guid, "
            "source_created_at_ns, parent_snapshot_id, snapshot_type, "
            "manifest_root_object_id FROM snapshots "
            "ORDER BY commit_order DESC LIMIT 1"
        ).fetchone()
        return _snapshot_record(row) if row is not None else None

    def snapshot_by_commit_order(
        self, commit_order: int, *, conn: sqlite3.Connection | None = None
    ) -> SnapshotRecord | None:
        row = self._conn(conn).execute(
            "SELECT snapshot_id, commit_order, source_snapshot_guid, "
            "source_created_at_ns, parent_snapshot_id, snapshot_type, "
            "manifest_root_object_id FROM snapshots WHERE commit_order = ?",
            (int(commit_order),),
        ).fetchone()
        return _snapshot_record(row) if row is not None else None

    def count_snapshots(self, *, conn: sqlite3.Connection | None = None) -> int:
        row = self._conn(conn).execute("SELECT COUNT(*) FROM snapshots").fetchone()
        return int(row[0]) if row is not None else 0

    def delete_snapshots(
        self,
        ids: Sequence[str],
        *,
        conn: sqlite3.Connection | None = None,
    ) -> int:
        snapshot_ids = [str(value) for value in ids]
        if not snapshot_ids:
            return 0
        with self._write_conn(conn) as c:
            deleted = 0
            for chunk in _chunks(snapshot_ids, MAX_SQL_VARIABLES):
                placeholders = ",".join("?" for _ in chunk)
                row = c.execute(
                    "SELECT COUNT(*) FROM snapshots "
                    f"WHERE snapshot_id IN ({placeholders})",
                    chunk,
                ).fetchone()
                deleted += int(row[0]) if row is not None else 0
                c.execute(
                    f"DELETE FROM snapshots WHERE snapshot_id IN ({placeholders})",
                    chunk,
                )
        return deleted

    def replace_snapshot_entries(
        self,
        snapshot_id: str,
        rows: Iterable[tuple[int, str]],
        *,
        batch_size: int = 1000,
        conn: sqlite3.Connection | None = None,
    ) -> int:
        """Replace one snapshot's delta with the provided full logical view.

        Used when the chain head is rewritten to a BASE during compaction.
        ``rows`` are ``(path_id, entry_version_id)`` pairs.
        """
        if batch_size <= 0:
            raise ValidationError("batch_size must be positive")
        inserted = 0
        with self._write_conn(conn) as c:
            c.execute(
                "DELETE FROM snapshot_entries WHERE snapshot_id = ?",
                (snapshot_id,),
            )
            batch: list[tuple[str, int, str, str]] = []
            for path_id, version_id in rows:
                batch.append((snapshot_id, int(path_id), "UPSERT", version_id))
                if len(batch) >= batch_size:
                    c.executemany(
                        "INSERT INTO snapshot_entries(snapshot_id, path_id, op, "
                        "entry_version_id) VALUES(?,?,?,?)",
                        batch,
                    )
                    inserted += len(batch)
                    batch.clear()
            if batch:
                c.executemany(
                    "INSERT INTO snapshot_entries(snapshot_id, path_id, op, "
                    "entry_version_id) VALUES(?,?,?,?)",
                    batch,
                )
                inserted += len(batch)
        return inserted

    def set_snapshot_type(
        self,
        snapshot_id: str,
        snapshot_type: str,
        parent_snapshot_id: str | None = None,
        manifest_root_object_id: str | None = None,
        *,
        conn: sqlite3.Connection | None = None,
    ) -> None:
        if str(snapshot_type) not in (SnapshotType.BASE, SnapshotType.INCREMENTAL):
            raise ValidationError(f"invalid snapshot type: {snapshot_type!r}")
        with self._write_conn(conn) as c:
            cursor = c.execute(
                "UPDATE snapshots SET snapshot_type = ?, parent_snapshot_id = ?, "
                "manifest_root_object_id = ? WHERE snapshot_id = ?",
                (
                    str(snapshot_type),
                    parent_snapshot_id,
                    manifest_root_object_id,
                    snapshot_id,
                ),
            )
            if cursor.rowcount == 0:
                raise NotFoundError(f"snapshot not found: {snapshot_id}")

    # -- logical views -------------------------------------------------
    def materialize_view(
        self,
        snapshot_id: str,
        *,
        conn: sqlite3.Connection | None = None,
        table_prefix: str | None = None,
    ) -> str:
        """Create a TEMP table containing the full logical view of a snapshot."""

        c = self._conn(conn)
        target = self.get_snapshot(snapshot_id, conn=c)
        if target is None:
            raise NotFoundError(f"snapshot not found: {snapshot_id}")

        chain: list[SnapshotRecord] = [target]
        seen = {target.snapshot_id}
        current = target
        while str(current.snapshot_type) != SnapshotType.BASE:
            if not current.parent_snapshot_id:
                raise AppIntegrityError(
                    f"incremental snapshot {current.snapshot_id} has no parent"
                )
            parent = self.get_snapshot(current.parent_snapshot_id, conn=c)
            if parent is None:
                raise AppIntegrityError(
                    f"snapshot chain for {snapshot_id} references missing parent "
                    f"{current.parent_snapshot_id}"
                )
            if parent.snapshot_id in seen:
                raise AppIntegrityError(
                    f"snapshot chain for {snapshot_id} contains a cycle"
                )
            if parent.commit_order >= current.commit_order:
                raise AppIntegrityError(
                    f"snapshot chain for {snapshot_id} is not ordered by commit_order"
                )
            seen.add(parent.snapshot_id)
            chain.append(parent)
            current = parent
        if str(chain[-1].snapshot_type) != SnapshotType.BASE:
            raise AppIntegrityError(f"snapshot chain for {snapshot_id} has no BASE")
        ordered = list(reversed(chain))

        safe_id = re.sub(r"[^A-Za-z0-9_]", "_", snapshot_id)[:48] or "snapshot"
        prefix = table_prefix if table_prefix is not None else "_view_"
        if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", prefix):
            raise ValidationError(f"invalid table_prefix: {table_prefix!r}")
        table = f"{prefix}{safe_id}_{uuid.uuid4().hex}"
        quoted = _quote_identifier(table)
        c.execute(
            f"CREATE TEMP TABLE {quoted} ("
            "path_id INTEGER PRIMARY KEY, entry_version_id TEXT)"
        )
        try:
            for record in ordered:
                c.execute(
                    f"INSERT INTO {quoted}(path_id, entry_version_id) "
                    "SELECT path_id, entry_version_id FROM snapshot_entries "
                    "WHERE snapshot_id = ? AND op = 'UPSERT' "
                    "ON CONFLICT(path_id) DO UPDATE SET "
                    "entry_version_id = excluded.entry_version_id",
                    (record.snapshot_id,),
                )
                c.execute(
                    f"DELETE FROM {quoted} WHERE path_id IN ("
                    "SELECT path_id FROM snapshot_entries "
                    "WHERE snapshot_id = ? AND op = 'DELETE')",
                    (record.snapshot_id,),
                )
        except BaseException:
            c.execute(f"DROP TABLE IF EXISTS {quoted}")
            raise
        return table

    def drop_view(
        self, table: str, conn: sqlite3.Connection | None = None
    ) -> None:
        c = self._conn(conn)
        row = c.execute(
            "SELECT 1 FROM sqlite_temp_master WHERE type = 'table' AND name = ?",
            (table,),
        ).fetchone()
        if row is not None:
            quoted = _quote_identifier(table)
            for attempt in range(10):
                try:
                    c.execute(f"DROP TABLE {quoted}")
                    return
                except sqlite3.OperationalError as exc:
                    if "locked" not in str(exc).lower():
                        raise
                    time.sleep(0.05 * (attempt + 1))
            # A concurrent reader still holds this temporary view.  It has a
            # unique name and will never be reused, so leaving it is safer than
            # failing the whole restore/backup job.
            logger.warning("could not drop temporary view %s: still locked", table)

    def _view_select_sql(self, table: str, prefix: bytes | None) -> tuple[str, list[Any]]:
        quoted = _quote_identifier(table)
        sql = (
            "SELECT p.relative_path AS relative_path, "
            + ", ".join(f"ev.{column}" for column in _ENTRY_VERSION_COLUMNS)
            + f" FROM {quoted} v "
            "JOIN paths p ON p.path_id = v.path_id "
            "JOIN entry_versions ev ON ev.entry_version_id = v.entry_version_id"
        )
        params: list[Any] = []
        if prefix is not None:
            # Prefix semantics deliberately preserve a trailing slash:
            # ``b'/a/'`` selects the subtree *below* ``/a`` (lower ``b'/a/'``,
            # upper ``b'/a0'``), while ``b'/a'`` is a raw byte prefix.
            lower, upper = prefix_bounds(prefix)
            sql += " WHERE p.relative_path >= ?"
            params.append(lower)
            if upper is not None:
                sql += " AND p.relative_path < ?"
                params.append(upper)
        sql += " ORDER BY p.relative_path"
        return sql, params

    @_serialized_view_iter
    def view_entries(
        self,
        snapshot_id: str,
        *,
        limit: int | None = None,
        offset: int = 0,
        prefix: bytes | None = None,
        conn: sqlite3.Connection | None = None,
    ) -> Iterator[ViewEntry]:
        if offset < 0 or (limit is not None and limit < 0):
            raise ValidationError("limit/offset must be non-negative")
        c = self._conn(conn)
        table = self.materialize_view(snapshot_id, conn=c)
        try:
            sql, params = self._view_select_sql(table, prefix)
            if limit is None and offset:
                sql += " LIMIT -1 OFFSET ?"
                params.append(int(offset))
            elif limit is not None:
                sql += " LIMIT ? OFFSET ?"
                params.extend((int(limit), int(offset)))
            cursor = c.execute(sql, params)
            for row in cursor:
                yield ViewEntry(
                    path=bytes(row["relative_path"]),
                    version=_entry_version(row),
                )
        finally:
            self.drop_view(table, conn=c)

    @_serialized_view
    def view_get(
        self,
        snapshot_id: str,
        relative_path: bytes,
        *,
        conn: sqlite3.Connection | None = None,
    ) -> ViewEntry | None:
        path = normalize_relative_path(relative_path)
        c = self._conn(conn)
        table = self.materialize_view(snapshot_id, conn=c)
        try:
            quoted = _quote_identifier(table)
            row = c.execute(
                "SELECT p.relative_path AS relative_path, "
                + ", ".join(f"ev.{column}" for column in _ENTRY_VERSION_COLUMNS)
                + f" FROM {quoted} v "
                "JOIN paths p ON p.path_id = v.path_id "
                "JOIN entry_versions ev ON ev.entry_version_id = v.entry_version_id "
                "WHERE p.relative_path = ?",
                (path,),
            ).fetchone()
        finally:
            self.drop_view(table, conn=c)
        if row is None:
            return None
        return ViewEntry(path=bytes(row["relative_path"]), version=_entry_version(row))

    @_serialized_view
    def view_count(
        self, snapshot_id: str, *, conn: sqlite3.Connection | None = None
    ) -> int:
        c = self._conn(conn)
        table = self.materialize_view(snapshot_id, conn=c)
        try:
            row = c.execute(
                f"SELECT COUNT(*) FROM {_quote_identifier(table)}"
            ).fetchone()
            return int(row[0]) if row is not None else 0
        finally:
            self.drop_view(table, conn=c)

    @_serialized_view
    def search_view(
        self,
        snapshot_id: str,
        query: bytes,
        limit: int = 100,
        offset: int = 0,
        *,
        conn: sqlite3.Connection | None = None,
    ) -> list[ViewEntry]:
        """Literal substring search over paths.

        ``%``/``_`` are escaped so they match literally.  SQLite's ``LIKE`` does
        not operate on BLOB values, therefore the path is cast to TEXT for the
        LIKE branch; ``instr`` on the raw BLOB additionally supports arbitrary
        non-UTF-8 path bytes.
        """

        if limit < 0 or offset < 0:
            raise ValidationError("limit/offset must be non-negative")
        raw_query = bytes(query)
        escaped = bytearray()
        for byte in raw_query:
            if byte in (0x5C, 0x25, 0x5F):  # backslash, %, _
                escaped.append(0x5C)
            escaped.append(byte)
        pattern = b"%" + bytes(escaped) + b"%"
        c = self._conn(conn)
        table = self.materialize_view(snapshot_id, conn=c)
        try:
            sql = (
                "SELECT p.relative_path AS relative_path, "
                + ", ".join(f"ev.{column}" for column in _ENTRY_VERSION_COLUMNS)
                + f" FROM {_quote_identifier(table)} v "
                "JOIN paths p ON p.path_id = v.path_id "
                "JOIN entry_versions ev ON ev.entry_version_id = v.entry_version_id "
                "WHERE CAST(p.relative_path AS TEXT) LIKE CAST(? AS TEXT) ESCAPE '\\' "
                "OR instr(p.relative_path, ?) > 0 "
                "ORDER BY p.relative_path LIMIT ? OFFSET ?"
            )
            rows = c.execute(
                sql, (pattern, raw_query, int(limit), int(offset))
            ).fetchall()
            return [
                ViewEntry(path=bytes(row["relative_path"]), version=_entry_version(row))
                for row in rows
            ]
        finally:
            self.drop_view(table, conn=c)

    def browse_view(
        self,
        snapshot_id: str,
        prefix: bytes,
        limit: int | None = None,
        offset: int = 0,
        *,
        conn: sqlite3.Connection | None = None,
    ) -> list[ViewEntry]:
        return list(
            self.view_entries(
                snapshot_id,
                limit=limit,
                offset=offset,
                prefix=prefix,
                conn=conn,
            )
        )

    # -- comparison ----------------------------------------------------
    @staticmethod
    def _diff_classification_sql() -> str:
        return """
            CASE
                WHEN l.path_id IS NULL THEN 'ADDED'
                WHEN r.path_id IS NULL THEN 'REMOVED'
                WHEN le.entry_type IS NOT re.entry_type THEN 'TYPE_CHANGED'
                WHEN le.content_id IS NOT re.content_id
                    OR le.link_target IS NOT re.link_target
                    THEN 'CONTENT_CHANGED'
                WHEN le.mode IS NOT re.mode
                    OR le.uid IS NOT re.uid
                    OR le.gid IS NOT re.gid
                    OR le.acl_type IS NOT re.acl_type
                    OR le.acl_blob IS NOT re.acl_blob
                    OR le.birthtime_ns IS NOT re.birthtime_ns
                    OR le.mtime_ns IS NOT re.mtime_ns
                    OR le.ctime_ns IS NOT re.ctime_ns
                    OR le.inode IS NOT re.inode
                    OR le.nlink IS NOT re.nlink
                    THEN 'PROPS_CHANGED'
                ELSE 'UNCHANGED'
            END
        """

    def _diff_sql(
        self,
        left_table: str,
        right_table: str,
        prefix: bytes | None,
        *,
        full_join: bool = True,
    ) -> tuple[str, tuple[Any, ...]]:
        left = _quote_identifier(left_table)
        right = _quote_identifier(right_table)
        columns = (
            "COALESCE(l.path_id, r.path_id) AS path_id, "
            "p.relative_path AS relative_path, "
            "l.entry_version_id AS left_version_id, "
            "r.entry_version_id AS right_version_id, "
            f"{self._diff_classification_sql()} AS classification"
        )
        joins = (
            "LEFT JOIN entry_versions le "
            "ON le.entry_version_id = l.entry_version_id "
            "LEFT JOIN entry_versions re "
            "ON re.entry_version_id = r.entry_version_id "
            "JOIN paths p ON p.path_id = COALESCE(l.path_id, r.path_id)"
        )
        prefix_sql = ""
        params: list[Any] = []
        if prefix is not None:
            lower, upper = prefix_bounds(prefix)
            prefix_sql = "p.relative_path >= ?"
            params.append(lower)
            if upper is not None:
                prefix_sql += " AND p.relative_path < ?"
                params.append(upper)

        def _where(extra: str | None = None) -> str:
            if extra and prefix_sql:
                return f"WHERE {extra} AND {prefix_sql}"
            if extra:
                return f"WHERE {extra}"
            return f"WHERE {prefix_sql}" if prefix_sql else ""

        if full_join:
            sql = (
                f"SELECT {columns} FROM {left} l "
                f"FULL OUTER JOIN {right} r ON l.path_id = r.path_id "
                f"{joins} {_where()}"
            )
            return sql, tuple(params)
        first = (
            f"SELECT {columns} FROM {left} l "
            f"LEFT JOIN {right} r ON l.path_id = r.path_id "
            f"{joins} {_where()}"
        )
        second = (
            f"SELECT {columns} FROM {right} r "
            f"LEFT JOIN {left} l ON l.path_id = r.path_id "
            f"{joins} {_where('l.path_id IS NULL')}"
        )
        return f"{first} UNION ALL {second}", tuple(params + params)

    def _versions_by_ids(
        self, conn: sqlite3.Connection, ids: Iterable[str]
    ) -> dict[str, EntryVersion]:
        unique = list(dict.fromkeys(ids))
        result: dict[str, EntryVersion] = {}
        for chunk in _chunks(unique, MAX_SQL_VARIABLES):
            placeholders = ",".join("?" for _ in chunk)
            rows = conn.execute(
                f"SELECT {_ENTRY_VERSION_SQL_COLUMNS} FROM entry_versions "
                f"WHERE entry_version_id IN ({placeholders})",
                chunk,
            ).fetchall()
            for row in rows:
                result[str(row["entry_version_id"])] = _entry_version(row)
        return result

    def compare_snapshots(
        self,
        left_snapshot_id: str,
        right_snapshot_id: str,
        *,
        limit: int | None = 100,
        offset: int = 0,
        prefix: bytes | None = None,
        conn: sqlite3.Connection | None = None,
    ) -> SnapshotDiffResult:
        if offset < 0 or (limit is not None and limit < 0):
            raise ValidationError("limit/offset must be non-negative")
        c = self._conn(conn)
        left_table = self.materialize_view(left_snapshot_id, conn=c)
        try:
            right_table = self.materialize_view(right_snapshot_id, conn=c)
            try:
                sql, params = self._diff_sql(
                    left_table, right_table, prefix, full_join=True
                )
                try:
                    count_rows = c.execute(
                        f"SELECT classification, COUNT(*) FROM ({sql}) "
                        "GROUP BY classification",
                        params,
                    ).fetchall()
                except sqlite3.OperationalError:
                    # SQLite < 3.39 has no FULL OUTER JOIN.
                    sql, params = self._diff_sql(
                        left_table, right_table, prefix, full_join=False
                    )
                    count_rows = c.execute(
                        f"SELECT classification, COUNT(*) FROM ({sql}) "
                        "GROUP BY classification",
                        params,
                    ).fetchall()
                counts = {name: 0 for name in DIFF_CLASSES}
                total = 0
                for row in count_rows:
                    key = str(row[0])
                    value = int(row[1])
                    counts[key] = counts.get(key, 0) + value
                    total += value

                if limit is None:
                    page_sql = (
                        "SELECT path_id, relative_path, left_version_id, "
                        "right_version_id, classification FROM "
                        f"({sql}) ORDER BY relative_path LIMIT -1 OFFSET ?"
                    )
                    page_params = params + (int(offset),)
                else:
                    page_sql = (
                        "SELECT path_id, relative_path, left_version_id, "
                        "right_version_id, classification FROM "
                        f"({sql}) ORDER BY relative_path LIMIT ? OFFSET ?"
                    )
                    page_params = params + (int(limit), int(offset))
                rows = c.execute(page_sql, page_params).fetchall()
                left_ids = [
                    str(row["left_version_id"])
                    for row in rows
                    if row["left_version_id"] is not None
                ]
                right_ids = [
                    str(row["right_version_id"])
                    for row in rows
                    if row["right_version_id"] is not None
                ]
                versions = self._versions_by_ids(c, left_ids + right_ids)
                items: list[DiffItem] = []
                for row in rows:
                    left_id = row["left_version_id"]
                    right_id = row["right_version_id"]
                    left_version = (
                        versions.get(str(left_id)) if left_id is not None else None
                    )
                    right_version = (
                        versions.get(str(right_id)) if right_id is not None else None
                    )
                    if left_id is not None and left_version is None:
                        raise AppIntegrityError(
                            f"missing entry version {left_id}"
                        )
                    if right_id is not None and right_version is None:
                        raise AppIntegrityError(
                            f"missing entry version {right_id}"
                        )
                    items.append(
                        DiffItem(
                            path_id=int(row["path_id"]),
                            path=bytes(row["relative_path"]),
                            classification=str(row["classification"]),
                            left=left_version,
                            right=right_version,
                        )
                    )
            finally:
                self.drop_view(right_table, conn=c)
        finally:
            self.drop_view(left_table, conn=c)
        return SnapshotDiffResult(
            left_snapshot_id=left_snapshot_id,
            right_snapshot_id=right_snapshot_id,
            items=tuple(items),
            counts=counts,
            total=total,
        )

    # -- reachability --------------------------------------------------
    def object_ids_for_snapshot(
        self, snapshot_id: str, *, conn: sqlite3.Connection | None = None
    ) -> set[str]:
        c = self._conn(conn)
        table = self.materialize_view(snapshot_id, conn=c)
        try:
            rows = c.execute(
                "SELECT DISTINCT cs.object_id FROM "
                f"{_quote_identifier(table)} v "
                "JOIN entry_versions ev ON ev.entry_version_id = v.entry_version_id "
                "JOIN content_segments cs ON cs.content_id = ev.content_id"
            ).fetchall()
            object_ids = {str(row[0]) for row in rows}
        finally:
            self.drop_view(table, conn=c)
        snapshot = self.get_snapshot(snapshot_id, conn=c)
        if snapshot is not None and snapshot.manifest_root_object_id:
            object_ids.add(snapshot.manifest_root_object_id)
        return object_ids

    def object_ids_for_snapshots(
        self,
        snapshot_ids: Iterable[str],
        *,
        conn: sqlite3.Connection | None = None,
    ) -> set[str]:
        c = self._conn(conn)
        result: set[str] = set()
        for snapshot_id in snapshot_ids:
            result.update(self.object_ids_for_snapshot(snapshot_id, conn=c))
        return result

    def all_referenced_object_ids(
        self, *, conn: sqlite3.Connection | None = None
    ) -> set[str]:
        """Conservative union of every object reachable from any snapshot."""

        rows = self._conn(conn).execute(
            "SELECT DISTINCT cs.object_id FROM snapshot_entries se "
            "JOIN entry_versions ev "
            "ON ev.entry_version_id = se.entry_version_id "
            "JOIN content_segments cs ON cs.content_id = ev.content_id "
            "UNION "
            "SELECT manifest_root_object_id FROM snapshots "
            "WHERE manifest_root_object_id IS NOT NULL"
        ).fetchall()
        return {str(row[0]) for row in rows}

    def refresh_files(
        self,
        snapshot_id: str | None = None,
        *,
        conn: sqlite3.Connection | None = None,
    ) -> int:
        """Refresh the ``files`` current-path view from a snapshot's logical view."""
        c = self._conn(conn)
        target = (
            self.get_snapshot(snapshot_id, conn=c)
            if snapshot_id is not None
            else self.latest_snapshot(conn=c)
        )
        if target is None:
            with self._write_conn(conn) as writer:
                writer.execute("DELETE FROM files")
            return 0
        table = self.materialize_view(target.snapshot_id, conn=c)
        try:
            with self._write_conn(conn) as writer:
                writer.execute("DELETE FROM files")
                writer.execute(
                    "INSERT INTO files(path_id, entry_version_id) "
                    f"SELECT path_id, entry_version_id FROM {_quote_identifier(table)} "
                    "WHERE entry_version_id IS NOT NULL"
                )
                row = writer.execute("SELECT COUNT(*) FROM files").fetchone()
            return int(row[0]) if row is not None else 0
        finally:
            self.drop_view(table, conn=c)

    # -- stats / inode helpers ----------------------------------------
    def stats(self, *, conn: sqlite3.Connection | None = None) -> IndexStats:
        c = self._conn(conn)
        snapshot_count = c.execute("SELECT COUNT(*) FROM snapshots").fetchone()[0]
        path_count = c.execute("SELECT COUNT(*) FROM paths").fetchone()[0]
        entry_version_count = c.execute(
            "SELECT COUNT(*) FROM entry_versions"
        ).fetchone()[0]
        object_count = c.execute("SELECT COUNT(*) FROM objects").fetchone()[0]
        object_bytes = c.execute(
            "SELECT COALESCE(SUM(ciphertext_size), 0) FROM objects"
        ).fetchone()[0]
        current_file_count = c.execute("SELECT COUNT(*) FROM files").fetchone()[0]
        return IndexStats(
            snapshot_count=int(snapshot_count),
            path_count=int(path_count),
            entry_version_count=int(entry_version_count),
            object_count=int(object_count),
            object_bytes=int(object_bytes),
            current_file_count=int(current_file_count),
        )

    def inode_paths(
        self,
        snapshot_id: str,
        inode: int,
        *,
        conn: sqlite3.Connection | None = None,
    ) -> list[bytes]:
        c = self._conn(conn)
        table = self.materialize_view(snapshot_id, conn=c)
        try:
            rows = c.execute(
                "SELECT p.relative_path FROM "
                f"{_quote_identifier(table)} v "
                "JOIN entry_versions ev ON ev.entry_version_id = v.entry_version_id "
                "JOIN paths p ON p.path_id = v.path_id "
                "WHERE ev.inode = ? ORDER BY p.relative_path",
                (int(inode),),
            ).fetchall()
            return [bytes(row[0]) for row in rows]
        finally:
            self.drop_view(table, conn=c)

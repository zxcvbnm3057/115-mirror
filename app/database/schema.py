"""SQLite schema, migrations and enum-like constants.

This module is deliberately free of any I/O policy: it only knows how to turn a
fresh (or older) SQLite connection into a database that matches
:data:`SCHEMA_VERSION`.  Connection pragmas, writer queues and backup/switch
procedures live in :mod:`app.database.manager`.

Design notes (requirement 7.2):

* 115 file IDs and ZFS GUIDs are ``TEXT``.
* Paths, symlink targets and ACL blobs are ``BLOB`` because a POSIX path or ACL
  is an opaque byte string on the wire and must not be Unicode-normalised.
* Sizes, offsets and times are ``INTEGER``; ``*_ns`` values are UTC Unix
  nanoseconds and unknown creation times are ``NULL``.
* ``entry_versions`` stores the complete historical attributes.  ``snapshot_entries``
  is the immutable per-snapshot delta and the full logical view of a snapshot is
  reconstructed by replaying the chain from ``BASE`` (requirement 4.2).
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from enum import StrEnum
from typing import Final

from app.errors import SchemaVersionError

#: Version of the SQLite schema, tracked in ``PRAGMA user_version``.
SCHEMA_VERSION: Final[int] = 2

#: Version of the logical database format (used by cloud copies/catalogs).
DB_FORMAT_VERSION: Final[int] = 1


# ---------------------------------------------------------------------------
# Enum-like constants
# ---------------------------------------------------------------------------


class EntryType(StrEnum):
    FILE = "FILE"
    DIRECTORY = "DIRECTORY"
    SYMLINK = "SYMLINK"


class AclType(StrEnum):
    NONE = "NONE"
    POSIX = "POSIX"
    NFSV4 = "NFSV4"


class ObjectKind(StrEnum):
    DATA = "DATA"
    MANIFEST = "MANIFEST"
    CATALOG = "CATALOG"
    DATABASE_BACKUP = "DATABASE_BACKUP"


class SnapshotType(StrEnum):
    BASE = "BASE"
    INCREMENTAL = "INCREMENTAL"


class Op(StrEnum):
    UPSERT = "UPSERT"
    DELETE = "DELETE"


class TaskStatus(StrEnum):
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    ABANDONED = "ABANDONED"
    BLOCKED = "BLOCKED"


#: Statuses after which a task never continues in the same process.
TERMINAL_TASK_STATUSES: Final[frozenset[str]] = frozenset(
    {
        TaskStatus.COMPLETED,
        TaskStatus.FAILED,
        TaskStatus.CANCELLED,
        TaskStatus.ABANDONED,
    }
)

TASK_STATUSES: Final[frozenset[str]] = frozenset(status.value for status in TaskStatus)


class TaskPhase(StrEnum):
    """Phases from the state diagrams in requirement 12.2/12.3."""

    PLANNING = "PLANNING"
    PINNING = "PINNING"
    PROCESSING = "PROCESSING"
    COMPACTING = "COMPACTING"
    VERIFYING = "VERIFYING"
    PREPARING_INDEX = "PREPARING_INDEX"
    BACKING_UP_DB = "BACKING_UP_DB"
    COMMITTING = "COMMITTING"
    RECONCILING = "RECONCILING"
    APPLYING = "APPLYING"
    COMPLETED = "COMPLETED"
    ABORTING = "ABORTING"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    ABANDONED = "ABANDONED"
    BLOCKED = "BLOCKED"
    WAIT_GC = "WAIT_GC"
    GC_CHECK = "GC_CHECK"
    GC_BLOCKED = "GC_BLOCKED"
    RETIRING_CATALOG = "RETIRING_CATALOG"
    WAIT_DELETE_CONFIRMATION = "WAIT_DELETE_CONFIRMATION"
    GC_RECHECK = "GC_RECHECK"
    DELETING = "DELETING"
    GC_COMPLETED = "GC_COMPLETED"


class PublishState(StrEnum):
    INTENT = "INTENT"
    PUBLISHING = "PUBLISHING"
    PUBLISHED = "PUBLISHED"
    FAILED = "FAILED"
    UNCERTAIN = "UNCERTAIN"


class SwitchState(StrEnum):
    PENDING = "PENDING"
    SWITCHING = "SWITCHING"
    SWITCHED = "SWITCHED"
    FAILED = "FAILED"
    UNCERTAIN = "UNCERTAIN"


class GcState(StrEnum):
    CANDIDATE = "CANDIDATE"
    WAITING_WINDOW = "WAITING_WINDOW"
    CHECKING = "CHECKING"
    BLOCKED = "BLOCKED"
    RETIRING = "RETIRING"
    WAIT_DELETE_CONFIRMATION = "WAIT_DELETE_CONFIRMATION"
    DELETING = "DELETING"
    DELETED = "DELETED"
    FAILED = "FAILED"


class OperationType(StrEnum):
    UPLOAD = "UPLOAD"
    COMPLETE = "COMPLETE"
    VERIFY = "VERIFY"
    DELETE = "DELETE"
    MOVE = "MOVE"
    CATALOG_PUBLISH = "CATALOG_PUBLISH"


class OperationOutcome(StrEnum):
    PENDING = "PENDING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    UNCERTAIN = "UNCERTAIN"
    NOT_EXECUTED = "NOT_EXECUTED"
    CONFIRMED = "CONFIRMED"


# ---------------------------------------------------------------------------
# DDL
# ---------------------------------------------------------------------------

# Table creation order keeps FK targets available when ``foreign_keys=ON``.
_TABLE_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS paths (
        path_id INTEGER PRIMARY KEY AUTOINCREMENT,
        relative_path BLOB NOT NULL UNIQUE
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS index_meta (
        repo_id TEXT PRIMARY KEY,
        schema_version INTEGER NOT NULL,
        generation INTEGER NOT NULL DEFAULT 0,
        commit_id TEXT,
        source_dataset_guid TEXT,
        baseline_snapshot_id TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS snapshots (
        snapshot_id TEXT PRIMARY KEY,
        commit_order INTEGER NOT NULL UNIQUE,
        source_snapshot_guid TEXT NOT NULL,
        source_created_at_ns INTEGER NOT NULL,
        parent_snapshot_id TEXT,
        snapshot_type TEXT NOT NULL
            CHECK(snapshot_type IN ('BASE','INCREMENTAL')),
        manifest_root_object_id TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS entry_versions (
        entry_version_id TEXT PRIMARY KEY,
        path_id INTEGER NOT NULL REFERENCES paths(path_id),
        entry_type TEXT NOT NULL
            CHECK(entry_type IN ('FILE','DIRECTORY','SYMLINK')),
        content_id TEXT,
        link_target BLOB,
        mode INTEGER NOT NULL,
        uid INTEGER NOT NULL,
        gid INTEGER NOT NULL,
        acl_type TEXT NOT NULL DEFAULT 'NONE'
            CHECK(acl_type IN ('NONE','POSIX','NFSV4')),
        acl_blob BLOB,
        birthtime_ns INTEGER,
        mtime_ns INTEGER,
        ctime_ns INTEGER,
        inode INTEGER,
        nlink INTEGER
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS files (
        path_id INTEGER PRIMARY KEY
            REFERENCES paths(path_id) ON DELETE CASCADE,
        entry_version_id TEXT NOT NULL
            REFERENCES entry_versions(entry_version_id) ON DELETE CASCADE
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS file_contents (
        content_id TEXT PRIMARY KEY,
        plaintext_size INTEGER NOT NULL CHECK(plaintext_size >= 0),
        plaintext_sha1 TEXT NOT NULL,
        plaintext_blake3 TEXT NOT NULL,
        encrypted_size INTEGER NOT NULL CHECK(encrypted_size >= 0),
        crypto_format_version INTEGER NOT NULL,
        encrypted_header BLOB
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS objects (
        object_id TEXT PRIMARY KEY,
        object_kind TEXT NOT NULL
            CHECK(object_kind IN ('DATA','MANIFEST','CATALOG','DATABASE_BACKUP')),
        layout_version INTEGER NOT NULL,
        remote_parent_id TEXT,
        remote_file_id TEXT,
        remote_name TEXT,
        pick_code TEXT,
        ciphertext_size INTEGER NOT NULL CHECK(ciphertext_size >= 0),
        ciphertext_sha1 TEXT NOT NULL,
        verified_at_ns INTEGER
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS snapshot_entries (
        snapshot_id TEXT NOT NULL
            REFERENCES snapshots(snapshot_id) ON DELETE CASCADE,
        path_id INTEGER NOT NULL REFERENCES paths(path_id),
        op TEXT NOT NULL CHECK(op IN ('UPSERT','DELETE')),
        entry_version_id TEXT REFERENCES entry_versions(entry_version_id),
        PRIMARY KEY(snapshot_id, path_id),
        CHECK(
            (op = 'DELETE' AND entry_version_id IS NULL)
            OR (op = 'UPSERT' AND entry_version_id IS NOT NULL)
        )
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS content_segments (
        content_id TEXT NOT NULL
            REFERENCES file_contents(content_id) ON DELETE CASCADE,
        segment_no INTEGER NOT NULL CHECK(segment_no >= 0),
        object_id TEXT NOT NULL REFERENCES objects(object_id),
        file_cipher_offset INTEGER NOT NULL CHECK(file_cipher_offset >= 0),
        object_offset INTEGER NOT NULL CHECK(object_offset >= 0),
        segment_length INTEGER NOT NULL CHECK(segment_length > 0),
        PRIMARY KEY(content_id, segment_no)
    )
    """,
    # ------------------------------------------------------------------
    # Independent runtime ledger / repository configuration (requirement 7.2)
    # ------------------------------------------------------------------
    """
    CREATE TABLE IF NOT EXISTS tasks (
        task_id TEXT PRIMARY KEY,
        task_type TEXT NOT NULL,
        phase TEXT NOT NULL,
        status TEXT NOT NULL,
        source_snapshot_guid TEXT,
        temporary_index_path TEXT,
        replacement_task_id TEXT,
        started_at_ns INTEGER NOT NULL,
        finished_at_ns INTEGER,
        error_code TEXT,
        error_message TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS catalog_commits (
        commit_id TEXT PRIMARY KEY,
        task_id TEXT,
        generation INTEGER NOT NULL,
        catalog_object_id TEXT,
        catalog_sha1 TEXT,
        catalog_digest TEXT,
        sqlite_backup_object_id TEXT,
        publish_state TEXT NOT NULL,
        index_switch_state TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS remote_operations (
        operation_id TEXT PRIMARY KEY,
        task_id TEXT,
        object_id TEXT,
        operation_type TEXT NOT NULL,
        remote_parent_id TEXT,
        remote_file_id TEXT,
        remote_name TEXT,
        expected_size INTEGER,
        expected_sha1 TEXT,
        oss_bucket TEXT,
        oss_object_key TEXT,
        oss_endpoint TEXT,
        oss_upload_id TEXT,
        outcome TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS object_faults (
        object_id TEXT PRIMARY KEY,
        fault_code TEXT NOT NULL,
        detected_at_ns INTEGER NOT NULL,
        resolved_at_ns INTEGER
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS restore_pins (
        pin_id TEXT PRIMARY KEY,
        task_id TEXT,
        reason TEXT,
        created_at_ns INTEGER,
        released_at_ns INTEGER
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS restore_entries (
        entry_id TEXT PRIMARY KEY,
        pin_id TEXT,
        snapshot_id TEXT,
        relative_path BLOB,
        expected_sha1 TEXT,
        expected_size INTEGER,
        state TEXT,
        updated_at_ns INTEGER
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS gc_candidates (
        object_id TEXT PRIMARY KEY,
        remote_file_id TEXT,
        remote_parent_id TEXT,
        reason TEXT,
        state TEXT NOT NULL,
        discovered_at_ns INTEGER NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        next_attempt_ns INTEGER,
        last_error TEXT,
        confirmed_at_ns INTEGER
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS repository_config (
        repo_id TEXT NOT NULL,
        "key" TEXT NOT NULL,
        value_json TEXT NOT NULL,
        PRIMARY KEY(repo_id, "key")
    )
    """,
)

_INDEX_STATEMENTS: tuple[str, ...] = (
    "CREATE INDEX IF NOT EXISTS idx_snapshots_commit_order "
    "ON snapshots(commit_order)",
    "CREATE INDEX IF NOT EXISTS idx_snapshot_entries_snapshot "
    "ON snapshot_entries(snapshot_id)",
    "CREATE INDEX IF NOT EXISTS idx_entry_versions_path "
    "ON entry_versions(path_id)",
    "CREATE INDEX IF NOT EXISTS idx_content_segments_object_content "
    "ON content_segments(object_id, content_id)",
    "CREATE INDEX IF NOT EXISTS idx_objects_remote_file "
    "ON objects(remote_file_id)",
    "CREATE INDEX IF NOT EXISTS idx_paths_relative_path "
    "ON paths(relative_path)",
    "CREATE INDEX IF NOT EXISTS idx_gc_candidates_state "
    "ON gc_candidates(state)",
    "CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status)",
    "CREATE INDEX IF NOT EXISTS idx_catalog_commits_generation "
    "ON catalog_commits(generation)",
    "CREATE INDEX IF NOT EXISTS idx_restore_entries_pin "
    "ON restore_entries(pin_id)",
    "CREATE INDEX IF NOT EXISTS idx_files_entry_version "
    "ON files(entry_version_id)",
)

#: All schema statements of the current format, one SQL statement per entry.
DDL: tuple[str, ...] = _TABLE_STATEMENTS + _INDEX_STATEMENTS

#: Every non-temporary table created by :data:`DDL`.
SCHEMA_TABLES: tuple[str, ...] = (
    "index_meta",
    "paths",
    "snapshots",
    "entry_versions",
    "files",
    "file_contents",
    "objects",
    "snapshot_entries",
    "content_segments",
    "tasks",
    "catalog_commits",
    "remote_operations",
    "object_faults",
    "restore_pins",
    "restore_entries",
    "gc_candidates",
    "repository_config",
)

# ``scan_current`` is a task-scoped full-scan staging table.  It is created on
# demand and dropped after reconciliation (requirement 7.4), so it is not part
# of the permanently published schema.
CREATE_SCAN_STATE_SQL: Final[str] = """
CREATE TABLE IF NOT EXISTS scan_state (
    task_id TEXT PRIMARY KEY,
    complete INTEGER NOT NULL DEFAULT 0
)
"""


CREATE_SCAN_CURRENT_SQL: Final[str] = """
CREATE TABLE IF NOT EXISTS scan_current (
    task_id TEXT NOT NULL,
    relative_path BLOB NOT NULL,
    entry_type TEXT NOT NULL
        CHECK(entry_type IN ('FILE','DIRECTORY','SYMLINK')),
    content_id TEXT,
    link_target BLOB,
    mode INTEGER NOT NULL DEFAULT 0,
    uid INTEGER NOT NULL DEFAULT 0,
    gid INTEGER NOT NULL DEFAULT 0,
    acl_type TEXT NOT NULL DEFAULT 'NONE'
        CHECK(acl_type IN ('NONE','POSIX','NFSV4')),
    acl_blob BLOB,
    birthtime_ns INTEGER,
    mtime_ns INTEGER,
    ctime_ns INTEGER,
    inode INTEGER,
    nlink INTEGER,
    size INTEGER NOT NULL DEFAULT 0,
    plaintext_sha1 TEXT,
    plaintext_blake3 TEXT,
    PRIMARY KEY(task_id, relative_path)
) WITHOUT ROWID
"""

DROP_SCAN_CURRENT_SQL: Final[str] = "DROP TABLE IF EXISTS scan_current"


@dataclass(frozen=True, slots=True)
class Migration:
    """One forward-only schema migration."""

    version: int
    description: str
    statements: tuple[str, ...]


MIGRATIONS: tuple[Migration, ...] = (
    Migration(
        version=1,
        description="initial index + ledger schema",
        statements=DDL,
    ),
    Migration(
        version=2,
        description="persist strong manifest ciphertext identity",
        statements=("ALTER TABLE objects ADD COLUMN ciphertext_sha256 TEXT NOT NULL DEFAULT ''",),
    ),
)


# ---------------------------------------------------------------------------
# Migration helpers
# ---------------------------------------------------------------------------


def current_schema_version(conn: sqlite3.Connection) -> int:
    """Return the schema version stored in ``PRAGMA user_version``."""

    row = conn.execute("PRAGMA user_version").fetchone()
    return int(row[0]) if row is not None else 0


def _set_schema_version(conn: sqlite3.Connection, version: int) -> None:
    # PRAGMA statements cannot take bound parameters; ``int`` conversion above
    # guarantees this is a number, never caller-controlled SQL.
    conn.execute(f"PRAGMA user_version = {int(version)}")


def apply_migrations(conn: sqlite3.Connection) -> int:
    """Apply pending migrations and return the resulting schema version.

    The function is idempotent and safe to call on an already-current database.
    A database written by a *newer* application version is rejected instead of
    being silently downgraded or modified (requirement 7.5/12.1).
    """

    conn.execute("PRAGMA foreign_keys = ON")
    version = current_schema_version(conn)
    if version > SCHEMA_VERSION:
        raise SchemaVersionError(
            f"database schema version {version} is newer than supported "
            f"version {SCHEMA_VERSION}",
            details={"database_version": version, "supported_version": SCHEMA_VERSION},
        )
    if version == SCHEMA_VERSION:
        return version

    owns_transaction = not conn.in_transaction
    for migration in MIGRATIONS:
        if migration.version <= version:
            continue
        if migration.version != version + 1:
            raise SchemaVersionError(
                f"missing migration between schema versions {version} and "
                f"{migration.version}",
                details={"current": version, "next": migration.version},
            )
        if owns_transaction:
            conn.execute("BEGIN IMMEDIATE")
        try:
            for statement in migration.statements:
                conn.execute(statement)
            _set_schema_version(conn, migration.version)
            if owns_transaction:
                conn.commit()
        except BaseException:
            if owns_transaction and conn.in_transaction:
                conn.rollback()
            raise
        version = migration.version
    return version


def create_scan_current(conn: sqlite3.Connection, *, replace: bool = False) -> None:
    """Create the task-scoped full-scan staging table.

    ``replace=True`` drops a previous staging table first, which is useful when
    a task restarts and must not reuse a partially validated scan.
    """

    if replace:
        conn.execute(DROP_SCAN_CURRENT_SQL)
    conn.execute(CREATE_SCAN_CURRENT_SQL)


def drop_scan_current(conn: sqlite3.Connection) -> None:
    conn.execute(DROP_SCAN_CURRENT_SQL)
    conn.execute("DROP TABLE IF EXISTS scan_state")

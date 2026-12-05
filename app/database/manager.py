"""SQLite connection management, durability, backup and single-writer queue.

The production process keeps exactly one read-write connection per database.
All writes are serialised through :class:`WriteQueue`; readers use short-lived
read-only connections so a long-running query never blocks the writer queue and
a WAL checkpoint can reclaim space (requirements 7.1 and 7.3).
"""

from __future__ import annotations

import concurrent.futures
import contextlib
import os
import queue
import re
import sqlite3
import threading
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TypeVar

from app.database.schema import (
    DB_FORMAT_VERSION,
    SCHEMA_VERSION,
    apply_migrations,
    current_schema_version,
)
from app.errors import (
    ConflictError,
    NotFoundError,
    SchemaVersionError,
    ValidationError,
)
from app.errors import (
    IntegrityError as AppIntegrityError,
)
from app.utils.atomic import fsync_directory, write_json
from app.utils.time import utc_now_ns

T = TypeVar("T")

_PRAGMA_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_PRAGMA_VALUE_RE = re.compile(r"^[A-Za-z0-9_+.\-]+$")
_WAL_CHECKPOINT_MODES = frozenset({"PASSIVE", "FULL", "RESTART", "TRUNCATE"})


@dataclass(frozen=True, slots=True)
class BackupResult:
    """Result of a consistent SQLite backup."""

    path: Path
    size_bytes: int
    pages: int


def _fsync_file(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _readonly_uri(path: Path) -> str:
    return f"{path.as_uri()}?mode=ro"


def _verify_sqlite_file(
    path: Path,
    *,
    expected_schema_version: int | None = None,
    busy_timeout_ms: int = 5000,
) -> int:
    """Verify a database file via a read-only connection.

    Returns the schema version.  ``quick_check`` catches structural corruption
    without the (potentially very slow) full ``integrity_check``; callers that
    need the expensive check can run :meth:`Database.integrity_check`.
    """

    if not path.is_file():
        raise AppIntegrityError(f"database file does not exist: {path}")
    try:
        conn = sqlite3.connect(
            _readonly_uri(path),
            uri=True,
            timeout=max(0.001, busy_timeout_ms / 1000.0),
            isolation_level=None,
            check_same_thread=False,
        )
    except sqlite3.DatabaseError as exc:
        raise AppIntegrityError(f"cannot open database file {path}: {exc}") from exc
    try:
        conn.execute(f"PRAGMA busy_timeout = {int(busy_timeout_ms)}")
        try:
            rows = conn.execute("PRAGMA quick_check").fetchall()
        except sqlite3.DatabaseError as exc:
            raise AppIntegrityError(
                f"quick_check failed for {path}: {exc}", details={"path": str(path)}
            ) from exc
        messages = [str(row[0]) for row in rows]
        if messages != ["ok"]:
            raise AppIntegrityError(
                f"database integrity check failed for {path}",
                details={"path": str(path), "messages": messages},
            )
        version = current_schema_version(conn)
        if expected_schema_version is not None and version != expected_schema_version:
            raise SchemaVersionError(
                f"database {path} has schema version {version}, expected "
                f"{expected_schema_version}",
                details={
                    "path": str(path),
                    "database_version": version,
                    "expected_version": expected_schema_version,
                },
            )
        return version
    finally:
        conn.close()


class Database:
    """A SQLite database with the project-wide pragmas.

    ``readonly=True`` opens an immutable-at-the-filesystem-level URI
    (``mode=ro``) and refuses write helpers.  A read-only instance is useful for
    the Web UI and for post-publish verification.
    """

    def __init__(
        self,
        path: str | Path,
        *,
        readonly: bool = False,
        create: bool = True,
        busy_timeout_ms: int = 5000,
        pragmas: Mapping[str, Any] | None = None,
    ) -> None:
        self.path = Path(path).expanduser().resolve()
        self.readonly = bool(readonly)
        self.create = bool(create)
        self.busy_timeout_ms = max(0, int(busy_timeout_ms))
        self.pragmas = dict(pragmas or {})
        if self.path.name == ":memory:" or str(path) == ":memory:":
            raise ValidationError("in-memory databases are not supported")

        if not self.readonly:
            if not self.create and not self.path.exists():
                raise NotFoundError(f"database does not exist: {self.path}")
            if self.create:
                self.path.parent.mkdir(parents=True, exist_ok=True)
        elif not self.path.is_file():
            raise NotFoundError(f"database does not exist: {self.path}")

        self._conn: sqlite3.Connection | None = self._open()
        self._closed = False

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------
    def _open(self) -> sqlite3.Connection:
        if self.readonly:
            return self._connect_readonly()
        return self._connect_readwrite()

    def _connect_readwrite(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            str(self.path),
            timeout=max(0.001, self.busy_timeout_ms / 1000.0),
            isolation_level=None,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        try:
            self._configure_common(conn)
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("PRAGMA synchronous = FULL")
            conn.execute("PRAGMA cache_size = -262144")
            conn.execute("PRAGMA temp_store = MEMORY")
            conn.execute("PRAGMA mmap_size = 1073741824")
            self._apply_custom_pragmas(conn)
        except BaseException:
            conn.close()
            raise
        return conn

    def _connect_readonly(self) -> sqlite3.Connection:
        try:
            conn = sqlite3.connect(
                _readonly_uri(self.path),
                uri=True,
                timeout=max(0.001, self.busy_timeout_ms / 1000.0),
                isolation_level=None,
                check_same_thread=False,
            )
        except sqlite3.DatabaseError as exc:
            raise NotFoundError(
                f"cannot open read-only database: {self.path}: {exc}"
            ) from exc
        conn.row_factory = sqlite3.Row
        try:
            self._configure_common(conn)
        except BaseException:
            conn.close()
            raise
        return conn

    def _configure_common(self, conn: sqlite3.Connection) -> None:
        conn.execute(f"PRAGMA busy_timeout = {self.busy_timeout_ms}")
        conn.execute("PRAGMA foreign_keys = ON")
        if self.readonly:
            conn.execute("PRAGMA temp_store = MEMORY")

    def _apply_custom_pragmas(self, conn: sqlite3.Connection) -> None:
        for name, value in self.pragmas.items():
            if not _PRAGMA_NAME_RE.match(name):
                raise ValidationError(f"invalid pragma name: {name!r}")
            if isinstance(value, bool):
                text_value = "1" if value else "0"
            elif isinstance(value, int):
                text_value = str(value)
            elif isinstance(value, float):
                text_value = repr(value)
            else:
                text_value = str(value)
                if not _PRAGMA_VALUE_RE.match(text_value):
                    raise ValidationError(
                        f"invalid pragma value for {name!r}: {value!r}"
                    )
            conn.execute(f"PRAGMA {name} = {text_value}")

    @property
    def connection(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError("database connection is closed")
        return self._conn

    @property
    def closed(self) -> bool:
        return self._conn is None

    def close(self) -> None:
        conn, self._conn = self._conn, None
        if conn is not None:
            conn.close()
            self._closed = True

    def __enter__(self) -> Database:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    @contextmanager
    def read_connection(self) -> Iterator[sqlite3.Connection]:
        """Yield a fresh read-only connection; always closes it afterwards."""

        if not self.path.is_file():
            raise NotFoundError(f"database does not exist: {self.path}")
        conn = self._connect_readonly()
        try:
            yield conn
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Small direct helpers (single-writer contract; use WriteQueue for writes)
    # ------------------------------------------------------------------
    def _require_rw(self) -> sqlite3.Connection:
        if self.readonly:
            raise RuntimeError("database was opened read-only")
        return self.connection

    def execute(
        self, sql: str, params: Iterable[Any] | Mapping[str, Any] = ()
    ) -> sqlite3.Cursor:
        return self._require_rw().execute(sql, params)

    def executemany(
        self, sql: str, params: Iterable[Iterable[Any] | Mapping[str, Any]]
    ) -> sqlite3.Cursor:
        return self._require_rw().executemany(sql, params)

    def query_one(
        self, sql: str, params: Iterable[Any] | Mapping[str, Any] = ()
    ) -> sqlite3.Row | None:
        return self._require_rw().execute(sql, params).fetchone()

    def query_all(
        self, sql: str, params: Iterable[Any] | Mapping[str, Any] = ()
    ) -> list[sqlite3.Row]:
        return list(self._require_rw().execute(sql, params).fetchall())

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Run a short ``BEGIN IMMEDIATE`` transaction.

        Nested calls join the transaction already open on the connection.  A
        :class:`WriteQueue` callback also runs inside one, so index methods can
        freely combine several statements.
        """

        conn = self._require_rw()
        owns_transaction = not conn.in_transaction
        if owns_transaction:
            conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
        except BaseException:
            if owns_transaction and conn.in_transaction:
                conn.rollback()
            raise
        if owns_transaction:
            try:
                conn.commit()
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise

    # ------------------------------------------------------------------
    # Schema / metadata
    # ------------------------------------------------------------------
    def ensure_schema(self) -> int:
        """Create or migrate the schema; return the resulting version."""

        if self.readonly:
            version = current_schema_version(self.connection)
            if version != SCHEMA_VERSION:
                raise SchemaVersionError(
                    f"read-only database schema version {version} does not match "
                    f"supported version {SCHEMA_VERSION}",
                    details={"database_version": version},
                )
            return version
        version = apply_migrations(self.connection)
        if version != SCHEMA_VERSION:
            raise SchemaVersionError(
                f"migration ended at schema version {version}, expected "
                f"{SCHEMA_VERSION}"
            )
        return version

    def migrate(self) -> int:
        return self.ensure_schema()

    @property
    def schema_version(self) -> int:
        return current_schema_version(self.connection)

    def initialize_index(
        self,
        repo_id: str,
        *,
        source_dataset_guid: str | None = None,
        generation: int = 0,
        commit_id: str | None = None,
        baseline_snapshot_id: str | None = None,
        conn: sqlite3.Connection | None = None,
    ) -> dict[str, Any]:
        """Bind this index database to *repo_id* exactly once.

        Repeated calls for the same repository are idempotent.  A database that
        already belongs to another repository is a configuration conflict and
        must never be silently re-used (requirement 7.1: one database per repo).
        """

        if not isinstance(repo_id, str) or not repo_id.strip():
            raise ValidationError("repo_id must be a non-empty string")
        if generation < 0:
            raise ValidationError("generation must be non-negative")
        self.ensure_schema()
        if conn is None:
            with self.transaction() as opened:
                return self._initialize_index_in_transaction(
                    opened,
                    repo_id,
                    source_dataset_guid,
                    generation,
                    commit_id,
                    baseline_snapshot_id,
                )
        return self._initialize_index_in_transaction(
            conn,
            repo_id,
            source_dataset_guid,
            generation,
            commit_id,
            baseline_snapshot_id,
        )

    def _initialize_index_in_transaction(
        self,
        conn: sqlite3.Connection,
        repo_id: str,
        source_dataset_guid: str | None,
        generation: int,
        commit_id: str | None,
        baseline_snapshot_id: str | None,
    ) -> dict[str, Any]:
        rows = conn.execute(
            "SELECT repo_id, schema_version, generation, commit_id, "
            "source_dataset_guid, baseline_snapshot_id FROM index_meta"
        ).fetchall()
        if len(rows) > 1:
            raise AppIntegrityError(
                "index_meta contains more than one repository row",
                details={"count": len(rows)},
            )
        if not rows:
            conn.execute(
                "INSERT INTO index_meta(repo_id, schema_version, generation, "
                "commit_id, source_dataset_guid, baseline_snapshot_id) "
                "VALUES(?,?,?,?,?,?)",
                (
                    repo_id,
                    SCHEMA_VERSION,
                    int(generation),
                    commit_id,
                    source_dataset_guid,
                    baseline_snapshot_id,
                ),
            )
        else:
            row = rows[0]
            if row["repo_id"] != repo_id:
                raise ConflictError(
                    f"database belongs to repository {row['repo_id']!r}, "
                    f"not {repo_id!r}",
                    details={
                        "database_repo_id": row["repo_id"],
                        "requested_repo_id": repo_id,
                    },
                )
            if row["schema_version"] != SCHEMA_VERSION:
                conn.execute(
                    "UPDATE index_meta SET schema_version = ? WHERE repo_id = ?",
                    (SCHEMA_VERSION, repo_id),
                )
        row = conn.execute(
            "SELECT repo_id, schema_version, generation, commit_id, "
            "source_dataset_guid, baseline_snapshot_id FROM index_meta "
            "WHERE repo_id = ?",
            (repo_id,),
        ).fetchone()
        if row is None:  # pragma: no cover - defensive
            raise AppIntegrityError("failed to initialise index metadata")
        return dict(row)

    # ------------------------------------------------------------------
    # Maintenance
    # ------------------------------------------------------------------
    def integrity_check(self, full: bool = False) -> list[str]:
        pragma = "integrity_check" if full else "quick_check"
        rows = self.connection.execute(f"PRAGMA {pragma}").fetchall()
        return [str(row[0]) for row in rows]

    def wal_checkpoint(self, mode: str = "TRUNCATE") -> tuple[int, int, int]:
        normalized = str(mode).upper()
        if normalized not in _WAL_CHECKPOINT_MODES:
            raise ValidationError(f"invalid wal_checkpoint mode: {mode!r}")
        conn = self._require_rw()
        row = conn.execute(f"PRAGMA wal_checkpoint({normalized})").fetchone()
        if row is None:  # pragma: no cover - defensive
            return (0, 0, 0)
        return (int(row[0]), int(row[1]), int(row[2]))

    def vacuum(self) -> None:
        conn = self._require_rw()
        if conn.in_transaction:
            raise RuntimeError("VACUUM cannot run inside a transaction")
        conn.execute("VACUUM")

    def optimize(self) -> tuple[int, int, int]:
        checkpoint = self.wal_checkpoint("TRUNCATE")
        self._require_rw().execute("PRAGMA optimize")
        return checkpoint

    # ------------------------------------------------------------------
    # Backup and atomic switch
    # ------------------------------------------------------------------
    def backup_to(
        self,
        target_path: str | Path,
        *,
        chunk_pages: int = 256,
        progress: Callable[[int, int], None] | None = None,
    ) -> BackupResult:
        """Create a consistent copy without loading the database into memory.

        The copy is written to a sibling temporary file, fsynced, verified with
        ``quick_check`` and only then atomically renamed into place, so a crash
        never leaves a truncated file at *target_path*.  ``progress`` receives
        ``(pages_done, pages_total)``.
        """

        if chunk_pages <= 0:
            raise ValidationError("chunk_pages must be positive")
        target = Path(target_path).expanduser().resolve()
        if target == self.path:
            raise ValidationError("backup target must differ from the live database")
        target.parent.mkdir(parents=True, exist_ok=True)
        source = self.connection
        if source.in_transaction:
            raise RuntimeError("cannot back up inside a write transaction")
        if not self.readonly:
            self.wal_checkpoint("TRUNCATE")

        tmp_path = target.parent / f".{target.name}.{uuid.uuid4().hex}.tmp"
        dest: sqlite3.Connection | None = None
        total_pages = int(
            source.execute("PRAGMA page_count").fetchone()[0]  # type: ignore[index]
        )
        pages_done = 0

        def _on_progress(status: int, remaining: int, total: int) -> None:
            nonlocal pages_done, total_pages
            total_pages = int(total) or total_pages
            pages_done = max(pages_done, int(total) - int(remaining))
            if progress is not None:
                progress(pages_done, int(total))

        try:
            dest = sqlite3.connect(str(tmp_path), isolation_level=None)
            source.backup(dest, pages=chunk_pages, progress=_on_progress)
            # Make the standalone file self-contained: a WAL-mode header
            # without the accompanying -wal file is awkward to open read-only
            # in some deployment environments.
            dest.execute("PRAGMA journal_mode = DELETE")
            pages = int(dest.execute("PRAGMA page_count").fetchone()[0])
            dest.close()
            dest = None
            _fsync_file(tmp_path)
            _verify_sqlite_file(tmp_path, busy_timeout_ms=self.busy_timeout_ms)
            os.replace(tmp_path, target)
            fsync_directory(target.parent)
        except BaseException:
            if dest is not None:
                with contextlib.suppress(Exception):
                    dest.close()
            with contextlib.suppress(OSError):
                tmp_path.unlink()
            raise
        return BackupResult(
            path=target, size_bytes=target.stat().st_size, pages=pages
        )

    def atomic_switch_to(
        self,
        candidate_path: str | Path,
        *,
        previous_suffix: str = ".prev",
        intent_path: str | Path | None = None,
        fsync: bool = True,
    ) -> Path | None:
        """Replace the live database with a verified candidate.

        Sequence (requirement 7.6): verify the candidate, durably write the
        switch intent, close the writer, rename current to ``*.prev``, atomically
        rename the candidate into place, fsync the directory and reopen.  On any
        failure the previous database is restored and the connection reopened.

        Returns the path of the retained previous database, or ``None`` when no
        database existed before the switch.
        """

        if not previous_suffix or "/" in previous_suffix or "\x00" in previous_suffix:
            raise ValidationError("previous_suffix must be a plain filename suffix")
        if self.readonly:
            raise RuntimeError("cannot atomically switch a read-only database")
        candidate = Path(candidate_path).expanduser().resolve()
        if candidate == self.path:
            raise ValidationError("candidate path is the live database")
        if not candidate.is_file():
            raise NotFoundError(f"candidate database does not exist: {candidate}")
        if candidate.parent.stat().st_dev != self.path.parent.stat().st_dev:
            raise ValidationError(
                "candidate and live database must be on the same filesystem",
                details={"candidate": str(candidate), "live": str(self.path)},
            )
        if self.path.exists() and candidate.stat().st_dev != self.path.stat().st_dev:
            raise ValidationError(
                "candidate and live database must be on the same filesystem"
            )

        _verify_sqlite_file(
            candidate,
            expected_schema_version=SCHEMA_VERSION,
            busy_timeout_ms=self.busy_timeout_ms,
        )

        prev_path = self.path.with_name(self.path.name + previous_suffix)
        intent: dict[str, Any] = {
            "operation": "atomic_switch",
            "target": str(self.path),
            "candidate": str(candidate),
            "previous": str(prev_path),
            "schema_version": SCHEMA_VERSION,
            "db_format_version": DB_FORMAT_VERSION,
            "created_at_ns": utc_now_ns(),
        }
        if intent_path is not None:
            write_json(intent_path, intent)

        moved_old = False
        moved_candidate = False
        closed_for_switch = False
        try:
            _fsync_file(candidate)
            closed_for_switch = True
            self.close()
            if self.path.exists():
                os.replace(self.path, prev_path)
                moved_old = True
                if fsync:
                    fsync_directory(self.path.parent)
            os.replace(candidate, self.path)
            moved_candidate = True
            if fsync:
                fsync_directory(self.path.parent)
            self._conn = self._connect_readwrite()
            return prev_path if moved_old else None
        except BaseException:
            # Best-effort rollback.  The candidate is moved back so it can be
            # inspected; then the previous live database is restored.
            with contextlib.suppress(OSError):
                if moved_candidate and self.path.exists() and not candidate.exists():
                    os.replace(self.path, candidate)
                if moved_old and prev_path.exists():
                    os.replace(prev_path, self.path)
                if fsync:
                    fsync_directory(self.path.parent)
            if closed_for_switch and self._conn is None:
                with contextlib.suppress(Exception):
                    self._conn = self._connect_readwrite()
            raise

    # ------------------------------------------------------------------
    # Introspection helpers
    # ------------------------------------------------------------------
    def table_names(self) -> list[str]:
        rows = self.connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table' "
            "AND name NOT LIKE 'sqlite_%' ORDER BY name"
        ).fetchall()
        return [str(row[0]) for row in rows]


def prepare_candidate_index(
    path: str | Path,
    *,
    busy_timeout_ms: int = 5000,
    pragmas: Mapping[str, Any] | None = None,
) -> Database:
    """Create a fresh candidate index database with the current schema."""

    database = Database(
        path,
        readonly=False,
        create=True,
        busy_timeout_ms=busy_timeout_ms,
        pragmas=pragmas,
    )
    try:
        database.ensure_schema()
    except BaseException:
        database.close()
        raise
    return database


_SENTINEL = object()


class WriteQueue:
    """Serialise all writes through one daemon thread and one connection.

    ``submit`` returns a :class:`concurrent.futures.Future`.  The callback runs
    inside a single ``BEGIN IMMEDIATE`` transaction unless the connection is
    already in a transaction (a nested ``Database.transaction()`` joins it);
    a successful return commits, an exception rolls back and propagates through
    the future.  Callbacks must not call ``commit``/``rollback`` themselves.

    The queue is bounded: while the worker is busy producers block once
    ``max_pending`` callbacks are waiting.  Passing ``timeout`` to
    :meth:`submit` turns that wait into :class:`TimeoutError`.
    """

    def __init__(
        self,
        database: Database,
        *,
        max_pending: int = 1024,
        name: str = "db-writer",
    ) -> None:
        if database.readonly:
            raise ValidationError("WriteQueue requires a read-write database")
        if max_pending <= 0:
            raise ValidationError("max_pending must be positive")
        self.database = database
        self.max_pending = int(max_pending)
        self.name = name
        self._queue: queue.Queue[object] = queue.Queue(maxsize=self.max_pending)
        self._closed = False
        self._abandon = False
        self._close_lock = threading.Lock()
        self._thread = threading.Thread(
            target=self._run, name=name, daemon=True
        )
        self._thread.start()

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def alive(self) -> bool:
        return self._thread.is_alive()

    @property
    def pending(self) -> int:
        return self._queue.qsize()

    def submit(
        self,
        fn: Callable[[sqlite3.Connection], T],
        *,
        timeout: float | None = None,
    ) -> concurrent.futures.Future[T]:
        if self._closed:
            raise RuntimeError("write queue is closed")
        future: concurrent.futures.Future[T] = concurrent.futures.Future()
        item = (fn, future)
        try:
            if timeout is None:
                self._queue.put(item)
            else:
                self._queue.put(item, timeout=max(0.0, float(timeout)))
        except queue.Full as exc:
            raise TimeoutError(
                f"write queue {self.name!r} is full ({self.max_pending} pending)"
            ) from exc
        return future

    def _run(self) -> None:
        conn = self.database.connection
        while True:
            item = self._queue.get()
            if item is _SENTINEL:
                break
            fn, future = item  # type: ignore[misc]
            if self._abandon:
                if not future.done():  # type: ignore[union-attr]
                    future.set_exception(  # type: ignore[union-attr]
                        RuntimeError("write queue closed before execution")
                    )
                continue
            try:
                if not conn.in_transaction:
                    conn.execute("BEGIN IMMEDIATE")
                result = fn(conn)  # type: ignore[operator]
                if conn.in_transaction:
                    conn.commit()
                if not future.done():  # type: ignore[union-attr]
                    future.set_result(result)  # type: ignore[union-attr]
            except BaseException as exc:  # keep the writer thread alive
                with contextlib.suppress(Exception):
                    if conn.in_transaction:
                        conn.rollback()
                if not future.done():  # type: ignore[union-attr]
                    future.set_exception(exc)  # type: ignore[union-attr]

    def close(self, *, drain: bool = True) -> None:
        with self._close_lock:
            if self._closed:
                if self._thread.is_alive():
                    self._thread.join()
                return
            self._closed = True
            if not drain:
                self._abandon = True
            self._queue.put(_SENTINEL)
            self._thread.join()

    def __enter__(self) -> WriteQueue:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

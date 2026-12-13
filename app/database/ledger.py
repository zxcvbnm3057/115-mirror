"""Independent runtime ledger: tasks, commits, remote evidence, GC and pins.

The ledger has its own SQLite database and its own single writer.  It is kept
separate from the formal index so that switching the index never interrupts the
evidence needed to reconcile an in-flight task (requirement 7.1/7.2).

All write methods take an optional ``conn`` so that a whole state transition can
run through :class:`app.database.manager.WriteQueue` without nesting
transactions.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from typing import Any

from app.database.manager import Database
from app.database.schema import (
    TERMINAL_TASK_STATUSES,
    GcState,
    OperationOutcome,
    PublishState,
    SwitchState,
    TaskStatus,
)
from app.errors import (
    ConfigError,
    ConflictError,
    NotFoundError,
    ValidationError,
)
from app.utils.time import utc_now_ns

MAX_SQL_VARIABLES = 900


# ---------------------------------------------------------------------------
# Dataclasses
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class TaskRecord:
    task_id: str
    task_type: str
    phase: str
    status: str
    source_snapshot_guid: str | None = None
    temporary_index_path: str | None = None
    replacement_task_id: str | None = None
    started_at_ns: int = field(default_factory=utc_now_ns)
    finished_at_ns: int | None = None
    error_code: str | None = None
    error_message: str | None = None


@dataclass(frozen=True, slots=True)
class CatalogCommit:
    commit_id: str
    task_id: str | None = None
    generation: int = 0
    catalog_object_id: str | None = None
    catalog_sha1: str | None = None
    catalog_digest: str | None = None
    sqlite_backup_object_id: str | None = None
    publish_state: str = PublishState.INTENT
    index_switch_state: str = SwitchState.PENDING


@dataclass(frozen=True, slots=True)
class RemoteOperation:
    operation_id: str
    operation_type: str
    task_id: str | None = None
    object_id: str | None = None
    remote_parent_id: str | None = None
    remote_file_id: str | None = None
    remote_name: str | None = None
    expected_size: int | None = None
    expected_sha1: str | None = None
    oss_bucket: str | None = None
    oss_object_key: str | None = None
    oss_endpoint: str | None = None
    oss_upload_id: str | None = None
    outcome: str = OperationOutcome.PENDING


@dataclass(frozen=True, slots=True)
class GcCandidate:
    object_id: str
    remote_file_id: str | None = None
    remote_parent_id: str | None = None
    reason: str | None = None
    state: str = GcState.CANDIDATE
    discovered_at_ns: int = field(default_factory=utc_now_ns)
    attempts: int = 0
    next_attempt_ns: int | None = None
    last_error: str | None = None
    confirmed_at_ns: int | None = None


@dataclass(frozen=True, slots=True)
class RestorePin:
    pin_id: str
    task_id: str | None = None
    reason: str | None = None
    created_at_ns: int = field(default_factory=utc_now_ns)
    released_at_ns: int | None = None


@dataclass(frozen=True, slots=True)
class RestoreEntry:
    entry_id: str
    pin_id: str | None = None
    snapshot_id: str | None = None
    relative_path: bytes | None = None
    expected_sha1: str | None = None
    expected_size: int | None = None
    state: str | None = None
    updated_at_ns: int | None = None


@dataclass(frozen=True, slots=True)
class ObjectFault:
    object_id: str
    fault_code: str
    detected_at_ns: int = field(default_factory=utc_now_ns)
    resolved_at_ns: int | None = None


def _task(row: sqlite3.Row) -> TaskRecord:
    return TaskRecord(
        task_id=str(row["task_id"]),
        task_type=str(row["task_type"]),
        phase=str(row["phase"]),
        status=str(row["status"]),
        source_snapshot_guid=row["source_snapshot_guid"],
        temporary_index_path=row["temporary_index_path"],
        replacement_task_id=row["replacement_task_id"],
        started_at_ns=int(row["started_at_ns"]),
        finished_at_ns=row["finished_at_ns"],
        error_code=row["error_code"],
        error_message=row["error_message"],
    )


def _commit(row: sqlite3.Row) -> CatalogCommit:
    return CatalogCommit(
        commit_id=str(row["commit_id"]),
        task_id=row["task_id"],
        generation=int(row["generation"]),
        catalog_object_id=row["catalog_object_id"],
        catalog_sha1=row["catalog_sha1"],
        catalog_digest=row["catalog_digest"],
        sqlite_backup_object_id=row["sqlite_backup_object_id"],
        publish_state=str(row["publish_state"]),
        index_switch_state=str(row["index_switch_state"]),
    )


def _operation(row: sqlite3.Row) -> RemoteOperation:
    return RemoteOperation(
        operation_id=str(row["operation_id"]),
        operation_type=str(row["operation_type"]),
        task_id=row["task_id"],
        object_id=row["object_id"],
        remote_parent_id=row["remote_parent_id"],
        remote_file_id=row["remote_file_id"],
        remote_name=row["remote_name"],
        expected_size=row["expected_size"],
        expected_sha1=row["expected_sha1"],
        oss_bucket=row["oss_bucket"],
        oss_object_key=row["oss_object_key"],
        oss_endpoint=row["oss_endpoint"],
        oss_upload_id=row["oss_upload_id"],
        outcome=str(row["outcome"]),
    )


def _gc(row: sqlite3.Row) -> GcCandidate:
    return GcCandidate(
        object_id=str(row["object_id"]),
        remote_file_id=row["remote_file_id"],
        remote_parent_id=row["remote_parent_id"],
        reason=row["reason"],
        state=str(row["state"]),
        discovered_at_ns=int(row["discovered_at_ns"]),
        attempts=int(row["attempts"]),
        next_attempt_ns=row["next_attempt_ns"],
        last_error=row["last_error"],
        confirmed_at_ns=row["confirmed_at_ns"],
    )


def _pin(row: sqlite3.Row) -> RestorePin:
    return RestorePin(
        pin_id=str(row["pin_id"]),
        task_id=row["task_id"],
        reason=row["reason"],
        created_at_ns=(
            int(row["created_at_ns"]) if row["created_at_ns"] is not None else 0
        ),
        released_at_ns=row["released_at_ns"],
    )


def _restore_entry(row: sqlite3.Row) -> RestoreEntry:
    return RestoreEntry(
        entry_id=str(row["entry_id"]),
        pin_id=row["pin_id"],
        snapshot_id=row["snapshot_id"],
        relative_path=row["relative_path"],
        expected_sha1=row["expected_sha1"],
        expected_size=row["expected_size"],
        state=row["state"],
        updated_at_ns=row["updated_at_ns"],
    )


def _fault(row: sqlite3.Row) -> ObjectFault:
    return ObjectFault(
        object_id=str(row["object_id"]),
        fault_code=str(row["fault_code"]),
        detected_at_ns=int(row["detected_at_ns"]),
        resolved_at_ns=row["resolved_at_ns"],
    )


def _chunks(values: Sequence[Any], size: int) -> Iterator[Sequence[Any]]:
    for start in range(0, len(values), size):
        yield values[start : start + size]


# ---------------------------------------------------------------------------
# Ledger store
# ---------------------------------------------------------------------------


class LedgerStore:
    """Data access object for the independent runtime ledger."""

    def __init__(self, database: Database, repo_id: str) -> None:
        if not isinstance(repo_id, str) or not repo_id.strip():
            raise ValidationError("repo_id must be a non-empty string")
        self.db = database
        self.repo_id = repo_id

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

    # ------------------------------------------------------------------
    # Tasks
    # ------------------------------------------------------------------
    def create_task(
        self,
        record: TaskRecord | None = None,
        *,
        conn: sqlite3.Connection | None = None,
        **fields: Any,
    ) -> TaskRecord:
        if record is not None and fields:
            raise TypeError("pass either a TaskRecord or keyword fields, not both")
        if record is None:
            record = TaskRecord(**fields)
        with self._write_conn(conn) as c:
            try:
                c.execute(
                    "INSERT INTO tasks(task_id, task_type, phase, status, "
                    "source_snapshot_guid, temporary_index_path, "
                    "replacement_task_id, started_at_ns, finished_at_ns, "
                    "error_code, error_message) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        record.task_id,
                        record.task_type,
                        record.phase,
                        record.status,
                        record.source_snapshot_guid,
                        record.temporary_index_path,
                        record.replacement_task_id,
                        int(record.started_at_ns),
                        record.finished_at_ns,
                        record.error_code,
                        record.error_message,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise ConflictError(
                    f"task already exists: {record.task_id}",
                    details={"task_id": record.task_id},
                ) from exc
        return record

    def update_task(
        self,
        task_id: str,
        *,
        conn: sqlite3.Connection | None = None,
        **fields: Any,
    ) -> TaskRecord:
        allowed = {
            "task_type",
            "phase",
            "status",
            "source_snapshot_guid",
            "temporary_index_path",
            "replacement_task_id",
            "started_at_ns",
            "finished_at_ns",
            "error_code",
            "error_message",
        }
        self._update_row(
            "tasks", "task_id", task_id, allowed, fields, conn=conn
        )
        record = self.get_task(task_id, conn=conn)
        if record is None:  # pragma: no cover - guarded by _update_row
            raise NotFoundError(f"task not found: {task_id}")
        return record

    def get_task(
        self, task_id: str, *, conn: sqlite3.Connection | None = None
    ) -> TaskRecord | None:
        row = self._conn(conn).execute(
            "SELECT task_id, task_type, phase, status, source_snapshot_guid, "
            "temporary_index_path, replacement_task_id, started_at_ns, "
            "finished_at_ns, error_code, error_message FROM tasks "
            "WHERE task_id = ?",
            (task_id,),
        ).fetchone()
        return _task(row) if row is not None else None

    def list_tasks(
        self,
        limit: int = 100,
        offset: int = 0,
        status: str | None = None,
        *,
        conn: sqlite3.Connection | None = None,
    ) -> list[TaskRecord]:
        if limit <= 0 or offset < 0:
            return []
        sql = (
            "SELECT task_id, task_type, phase, status, source_snapshot_guid, "
            "temporary_index_path, replacement_task_id, started_at_ns, "
            "finished_at_ns, error_code, error_message FROM tasks"
        )
        params: list[Any] = []
        if status is not None:
            sql += " WHERE status = ?"
            params.append(str(status))
        sql += " ORDER BY started_at_ns DESC, task_id ASC LIMIT ? OFFSET ?"
        params.extend((int(limit), int(offset)))
        return [_task(row) for row in self._conn(conn).execute(sql, params)]

    def interrupt_running_tasks(
        self, now_ns: int | None = None, *, conn: sqlite3.Connection | None = None
    ) -> list[TaskRecord]:
        """Mark running tasks ``ABANDONED`` while preserving queued snapshots."""

        timestamp = int(now_ns if now_ns is not None else utc_now_ns())
        keep = tuple(sorted({*TERMINAL_TASK_STATUSES, TaskStatus.QUEUED}))
        placeholders = ",".join("?" for _ in keep)
        with self._write_conn(conn) as c:
            rows = c.execute(
                "SELECT task_id, task_type, phase, status, source_snapshot_guid, "
                "temporary_index_path, replacement_task_id, started_at_ns, "
                "finished_at_ns, error_code, error_message FROM tasks "
                f"WHERE status NOT IN ({placeholders})",
                keep,
            ).fetchall()
            abandoned = [
                replace(
                    _task(row),
                    status=TaskStatus.ABANDONED,
                    finished_at_ns=timestamp,
                    error_code=row["error_code"] or "INTERRUPTED",
                    error_message=row["error_message"] or "process restarted",
                )
                for row in rows
            ]
            if abandoned:
                c.execute(
                    "UPDATE tasks SET status = ?, finished_at_ns = ?, "
                    "error_code = COALESCE(error_code, 'INTERRUPTED'), "
                    "error_message = COALESCE(error_message, 'process restarted') "
                    f"WHERE status NOT IN ({placeholders})",
                    (TaskStatus.ABANDONED, timestamp, *keep),
                )
        return abandoned

    # ------------------------------------------------------------------
    # Catalog commits
    # ------------------------------------------------------------------
    def record_commit(
        self,
        commit: CatalogCommit | None = None,
        *,
        conn: sqlite3.Connection | None = None,
        **fields: Any,
    ) -> CatalogCommit:
        if commit is None:
            commit = CatalogCommit(**fields)
        elif fields:
            raise TypeError("pass either a CatalogCommit or fields, not both")
        with self._write_conn(conn) as c:
            try:
                c.execute(
                    "INSERT INTO catalog_commits(commit_id, task_id, generation, "
                    "catalog_object_id, catalog_sha1, catalog_digest, "
                    "sqlite_backup_object_id, publish_state, index_switch_state) "
                    "VALUES(?,?,?,?,?,?,?,?,?)",
                    (
                        commit.commit_id,
                        commit.task_id,
                        int(commit.generation),
                        commit.catalog_object_id,
                        commit.catalog_sha1,
                        commit.catalog_digest,
                        commit.sqlite_backup_object_id,
                        str(commit.publish_state),
                        str(commit.index_switch_state),
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise ConflictError(
                    f"catalog commit already exists: {commit.commit_id}",
                    details={"commit_id": commit.commit_id},
                ) from exc
        return commit

    def update_commit(
        self,
        commit_id: str,
        *,
        conn: sqlite3.Connection | None = None,
        **fields: Any,
    ) -> CatalogCommit:
        allowed = {
            "task_id",
            "generation",
            "catalog_object_id",
            "catalog_sha1",
            "catalog_digest",
            "sqlite_backup_object_id",
            "publish_state",
            "index_switch_state",
        }
        self._update_row(
            "catalog_commits", "commit_id", commit_id, allowed, fields, conn=conn
        )
        commit = self._get_commit(commit_id, conn=conn)
        if commit is None:  # pragma: no cover - guarded by _update_row
            raise NotFoundError(f"catalog commit not found: {commit_id}")
        return commit

    def _get_commit(
        self, commit_id: str, *, conn: sqlite3.Connection | None = None
    ) -> CatalogCommit | None:
        row = self._conn(conn).execute(
            "SELECT commit_id, task_id, generation, catalog_object_id, "
            "catalog_sha1, catalog_digest, sqlite_backup_object_id, "
            "publish_state, index_switch_state FROM catalog_commits "
            "WHERE commit_id = ?",
            (commit_id,),
        ).fetchone()
        return _commit(row) if row is not None else None

    def latest_commit(
        self, *, published_only: bool = False, conn: sqlite3.Connection | None = None
    ) -> CatalogCommit | None:
        where = "WHERE publish_state = ? " if published_only else ""
        row = self._conn(conn).execute(
            "SELECT commit_id, task_id, generation, catalog_object_id, "
            "catalog_sha1, catalog_digest, sqlite_backup_object_id, "
            "publish_state, index_switch_state FROM catalog_commits "
            f"{where}ORDER BY generation DESC, rowid DESC LIMIT 1",
            (PublishState.PUBLISHED,) if published_only else (),
        ).fetchone()
        return _commit(row) if row is not None else None

    def published_generations(self, *, conn: sqlite3.Connection | None = None) -> set[int]:
        rows = self._conn(conn).execute(
            "SELECT generation FROM catalog_commits WHERE publish_state = ?",
            (PublishState.PUBLISHED,),
        )
        return {int(row[0]) for row in rows}

    def list_commits(
        self, limit: int = 100, *, conn: sqlite3.Connection | None = None
    ) -> list[CatalogCommit]:
        if limit <= 0:
            return []
        rows = self._conn(conn).execute(
            "SELECT commit_id, task_id, generation, catalog_object_id, "
            "catalog_sha1, catalog_digest, sqlite_backup_object_id, "
            "publish_state, index_switch_state FROM catalog_commits "
            "ORDER BY generation DESC, rowid DESC LIMIT ?",
            (int(limit),),
        ).fetchall()
        return [_commit(row) for row in rows]

    def commit_by_generation(
        self, generation: int, *, conn: sqlite3.Connection | None = None
    ) -> CatalogCommit | None:
        row = self._conn(conn).execute(
            "SELECT commit_id, task_id, generation, catalog_object_id, "
            "catalog_sha1, catalog_digest, sqlite_backup_object_id, "
            "publish_state, index_switch_state FROM catalog_commits "
            "WHERE generation = ? ORDER BY rowid DESC LIMIT 1",
            (int(generation),),
        ).fetchone()
        return _commit(row) if row is not None else None

    # ------------------------------------------------------------------
    # Remote operations
    # ------------------------------------------------------------------
    def record_operation(
        self,
        operation: RemoteOperation | None = None,
        *,
        conn: sqlite3.Connection | None = None,
        **fields: Any,
    ) -> RemoteOperation:
        if operation is None:
            operation = RemoteOperation(**fields)
        elif fields:
            raise TypeError("pass either a RemoteOperation or fields, not both")
        with self._write_conn(conn) as c:
            try:
                c.execute(
                    "INSERT INTO remote_operations(operation_id, task_id, "
                    "object_id, operation_type, remote_parent_id, remote_file_id, "
                    "remote_name, expected_size, expected_sha1, oss_bucket, "
                    "oss_object_key, oss_endpoint, oss_upload_id, outcome) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        operation.operation_id,
                        operation.task_id,
                        operation.object_id,
                        operation.operation_type,
                        operation.remote_parent_id,
                        operation.remote_file_id,
                        operation.remote_name,
                        operation.expected_size,
                        operation.expected_sha1,
                        operation.oss_bucket,
                        operation.oss_object_key,
                        operation.oss_endpoint,
                        operation.oss_upload_id,
                        str(operation.outcome),
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise ConflictError(
                    f"remote operation already exists: {operation.operation_id}",
                    details={"operation_id": operation.operation_id},
                ) from exc
        return operation

    def update_operation_outcome(
        self,
        operation_id: str,
        outcome: str,
        *,
        conn: sqlite3.Connection | None = None,
        **fields: Any,
    ) -> RemoteOperation:
        allowed = {
            "task_id",
            "object_id",
            "operation_type",
            "remote_parent_id",
            "remote_file_id",
            "remote_name",
            "expected_size",
            "expected_sha1",
            "oss_bucket",
            "oss_object_key",
            "oss_endpoint",
            "oss_upload_id",
        }
        fields["outcome"] = str(outcome)
        allowed.add("outcome")
        self._update_row(
            "remote_operations",
            "operation_id",
            operation_id,
            allowed,
            fields,
            conn=conn,
        )
        operation = self.get_operation(operation_id, conn=conn)
        if operation is None:  # pragma: no cover
            raise NotFoundError(f"remote operation not found: {operation_id}")
        return operation

    def get_operation(
        self, operation_id: str, *, conn: sqlite3.Connection | None = None
    ) -> RemoteOperation | None:
        row = self._conn(conn).execute(
            "SELECT operation_id, task_id, object_id, operation_type, "
            "remote_parent_id, remote_file_id, remote_name, expected_size, "
            "expected_sha1, oss_bucket, oss_object_key, oss_endpoint, "
            "oss_upload_id, outcome FROM remote_operations "
            "WHERE operation_id = ?",
            (operation_id,),
        ).fetchone()
        return _operation(row) if row is not None else None

    def list_pending_operations(
        self, *, conn: sqlite3.Connection | None = None
    ) -> list[RemoteOperation]:
        rows = self._conn(conn).execute(
            "SELECT operation_id, task_id, object_id, operation_type, "
            "remote_parent_id, remote_file_id, remote_name, expected_size, "
            "expected_sha1, oss_bucket, oss_object_key, oss_endpoint, "
            "oss_upload_id, outcome FROM remote_operations "
            "WHERE outcome IN (?, ?) ORDER BY rowid",
            (OperationOutcome.PENDING, OperationOutcome.UNCERTAIN),
        ).fetchall()
        return [_operation(row) for row in rows]

    # ------------------------------------------------------------------
    # Garbage collection candidates
    # ------------------------------------------------------------------
    def upsert_gc_candidate(
        self,
        candidate: GcCandidate | None = None,
        *,
        conn: sqlite3.Connection | None = None,
        **fields: Any,
    ) -> GcCandidate:
        if candidate is None:
            candidate = GcCandidate(**fields)
        elif fields:
            raise TypeError("pass either a GcCandidate or fields, not both")
        with self._write_conn(conn) as c:
            c.execute(
                "INSERT INTO gc_candidates(object_id, remote_file_id, "
                "remote_parent_id, reason, state, discovered_at_ns, attempts, "
                "next_attempt_ns, last_error, confirmed_at_ns) "
                "VALUES(?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(object_id) DO UPDATE SET "
                "remote_file_id = excluded.remote_file_id, "
                "remote_parent_id = excluded.remote_parent_id, "
                "reason = excluded.reason, "
                "state = excluded.state, "
                "next_attempt_ns = excluded.next_attempt_ns, "
                "last_error = excluded.last_error, "
                "confirmed_at_ns = excluded.confirmed_at_ns",
                (
                    candidate.object_id,
                    candidate.remote_file_id,
                    candidate.remote_parent_id,
                    candidate.reason,
                    str(candidate.state),
                    int(candidate.discovered_at_ns),
                    int(candidate.attempts),
                    candidate.next_attempt_ns,
                    candidate.last_error,
                    candidate.confirmed_at_ns,
                ),
            )
        record = self.get_gc_candidate(candidate.object_id, conn=conn)
        if record is None:  # pragma: no cover
            raise NotFoundError(
                f"GC candidate not found after upsert: {candidate.object_id}"
            )
        return record

    def get_gc_candidate(
        self, object_id: str, *, conn: sqlite3.Connection | None = None
    ) -> GcCandidate | None:
        row = self._conn(conn).execute(
            "SELECT object_id, remote_file_id, remote_parent_id, reason, state, "
            "discovered_at_ns, attempts, next_attempt_ns, last_error, "
            "confirmed_at_ns FROM gc_candidates WHERE object_id = ?",
            (object_id,),
        ).fetchone()
        return _gc(row) if row is not None else None

    def list_gc_candidates(
        self,
        state: str | None = None,
        limit: int | None = None,
        *,
        conn: sqlite3.Connection | None = None,
    ) -> list[GcCandidate]:
        sql = (
            "SELECT object_id, remote_file_id, remote_parent_id, reason, state, "
            "discovered_at_ns, attempts, next_attempt_ns, last_error, "
            "confirmed_at_ns FROM gc_candidates"
        )
        params: list[Any] = []
        if state is not None:
            sql += " WHERE state = ?"
            params.append(str(state))
        sql += " ORDER BY discovered_at_ns ASC, object_id ASC"
        if limit is not None:
            if limit <= 0:
                return []
            sql += " LIMIT ?"
            params.append(int(limit))
        return [_gc(row) for row in self._conn(conn).execute(sql, params)]

    def update_gc_candidate(
        self,
        object_id: str,
        *,
        conn: sqlite3.Connection | None = None,
        **fields: Any,
    ) -> GcCandidate:
        allowed = {
            "remote_file_id",
            "remote_parent_id",
            "reason",
            "state",
            "discovered_at_ns",
            "attempts",
            "next_attempt_ns",
            "last_error",
            "confirmed_at_ns",
        }
        self._update_row(
            "gc_candidates", "object_id", object_id, allowed, fields, conn=conn
        )
        record = self.get_gc_candidate(object_id, conn=conn)
        if record is None:  # pragma: no cover
            raise NotFoundError(f"GC candidate not found: {object_id}")
        return record

    def delete_gc_candidate(
        self, object_id: str, *, conn: sqlite3.Connection | None = None
    ) -> bool:
        with self._write_conn(conn) as c:
            cursor = c.execute(
                "DELETE FROM gc_candidates WHERE object_id = ?", (object_id,)
            )
            return cursor.rowcount > 0

    # ------------------------------------------------------------------
    # Object faults
    # ------------------------------------------------------------------
    def record_fault(
        self,
        object_id: str | None = None,
        fault_code: str | None = None,
        detected_at_ns: int | None = None,
        *,
        conn: sqlite3.Connection | None = None,
        **fields: Any,
    ) -> ObjectFault:
        if object_id is None:
            object_id = fields.pop("object_id", None)
        if fault_code is None:
            fault_code = fields.pop("fault_code", None)
        if detected_at_ns is None:
            detected_at_ns = fields.pop("detected_at_ns", None)
        if fields:
            raise TypeError(f"unexpected fields: {sorted(fields)}")
        if not object_id or not fault_code:
            raise ValidationError("object_id and fault_code are required")
        timestamp = int(detected_at_ns if detected_at_ns is not None else utc_now_ns())
        with self._write_conn(conn) as c:
            c.execute(
                "INSERT INTO object_faults(object_id, fault_code, detected_at_ns, "
                "resolved_at_ns) VALUES(?,?,?,NULL) "
                "ON CONFLICT(object_id) DO UPDATE SET "
                "fault_code = excluded.fault_code, "
                "detected_at_ns = excluded.detected_at_ns, "
                "resolved_at_ns = NULL",
                (object_id, fault_code, timestamp),
            )
        record = self.get_fault(object_id, conn=conn)
        if record is None:  # pragma: no cover
            raise NotFoundError(f"object fault not found: {object_id}")
        return record

    def get_fault(
        self, object_id: str, *, conn: sqlite3.Connection | None = None
    ) -> ObjectFault | None:
        row = self._conn(conn).execute(
            "SELECT object_id, fault_code, detected_at_ns, resolved_at_ns "
            "FROM object_faults WHERE object_id = ?",
            (object_id,),
        ).fetchone()
        return _fault(row) if row is not None else None

    def resolve_fault(
        self,
        object_id: str,
        resolved_at_ns: int | None = None,
        *,
        conn: sqlite3.Connection | None = None,
    ) -> bool:
        timestamp = int(
            resolved_at_ns if resolved_at_ns is not None else utc_now_ns()
        )
        with self._write_conn(conn) as c:
            cursor = c.execute(
                "UPDATE object_faults SET resolved_at_ns = ? "
                "WHERE object_id = ? AND resolved_at_ns IS NULL",
                (timestamp, object_id),
            )
            return cursor.rowcount > 0

    def active_faults(
        self, *, conn: sqlite3.Connection | None = None
    ) -> list[ObjectFault]:
        rows = self._conn(conn).execute(
            "SELECT object_id, fault_code, detected_at_ns, resolved_at_ns "
            "FROM object_faults WHERE resolved_at_ns IS NULL "
            "ORDER BY detected_at_ns DESC, object_id ASC"
        ).fetchall()
        return [_fault(row) for row in rows]

    # ------------------------------------------------------------------
    # Restore pins / entries
    # ------------------------------------------------------------------
    def create_pin(
        self,
        pin: RestorePin | None = None,
        *,
        conn: sqlite3.Connection | None = None,
        **fields: Any,
    ) -> RestorePin:
        if pin is None:
            pin = RestorePin(**fields)
        elif fields:
            raise TypeError("pass either a RestorePin or fields, not both")
        with self._write_conn(conn) as c:
            try:
                c.execute(
                    "INSERT INTO restore_pins(pin_id, task_id, reason, "
                    "created_at_ns, released_at_ns) VALUES(?,?,?,?,?)",
                    (
                        pin.pin_id,
                        pin.task_id,
                        pin.reason,
                        int(pin.created_at_ns),
                        pin.released_at_ns,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise ConflictError(
                    f"restore pin already exists: {pin.pin_id}",
                    details={"pin_id": pin.pin_id},
                ) from exc
        return pin

    def release_pin(
        self,
        pin_id: str,
        released_at_ns: int | None = None,
        *,
        conn: sqlite3.Connection | None = None,
    ) -> bool:
        timestamp = int(
            released_at_ns if released_at_ns is not None else utc_now_ns()
        )
        with self._write_conn(conn) as c:
            cursor = c.execute(
                "UPDATE restore_pins SET released_at_ns = ? "
                "WHERE pin_id = ? AND released_at_ns IS NULL",
                (timestamp, pin_id),
            )
            return cursor.rowcount > 0

    def active_pins(
        self, *, conn: sqlite3.Connection | None = None
    ) -> list[RestorePin]:
        rows = self._conn(conn).execute(
            "SELECT pin_id, task_id, reason, created_at_ns, released_at_ns "
            "FROM restore_pins WHERE released_at_ns IS NULL "
            "ORDER BY created_at_ns ASC, pin_id ASC"
        ).fetchall()
        return [_pin(row) for row in rows]

    def add_restore_entry(
        self,
        entry: RestoreEntry | None = None,
        *,
        conn: sqlite3.Connection | None = None,
        **fields: Any,
    ) -> RestoreEntry:
        if entry is None:
            entry = RestoreEntry(**fields)
        elif fields:
            raise TypeError("pass either a RestoreEntry or fields, not both")
        with self._write_conn(conn) as c:
            try:
                c.execute(
                    "INSERT INTO restore_entries(entry_id, pin_id, snapshot_id, "
                    "relative_path, expected_sha1, expected_size, state, "
                    "updated_at_ns) VALUES(?,?,?,?,?,?,?,?)",
                    (
                        entry.entry_id,
                        entry.pin_id,
                        entry.snapshot_id,
                        entry.relative_path,
                        entry.expected_sha1,
                        entry.expected_size,
                        entry.state,
                        entry.updated_at_ns,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise ConflictError(
                    f"restore entry already exists: {entry.entry_id}",
                    details={"entry_id": entry.entry_id},
                ) from exc
        return entry

    def update_restore_entry(
        self,
        entry_id: str,
        *,
        conn: sqlite3.Connection | None = None,
        **fields: Any,
    ) -> RestoreEntry:
        allowed = {
            "pin_id",
            "snapshot_id",
            "relative_path",
            "expected_sha1",
            "expected_size",
            "state",
            "updated_at_ns",
        }
        self._update_row(
            "restore_entries", "entry_id", entry_id, allowed, fields, conn=conn
        )
        record = self.get_restore_entry(entry_id, conn=conn)
        if record is None:  # pragma: no cover
            raise NotFoundError(f"restore entry not found: {entry_id}")
        return record

    def get_restore_entry(
        self, entry_id: str, *, conn: sqlite3.Connection | None = None
    ) -> RestoreEntry | None:
        row = self._conn(conn).execute(
            "SELECT entry_id, pin_id, snapshot_id, relative_path, "
            "expected_sha1, expected_size, state, updated_at_ns "
            "FROM restore_entries WHERE entry_id = ?",
            (entry_id,),
        ).fetchone()
        return _restore_entry(row) if row is not None else None

    def restore_entries_for_pin(
        self, pin_id: str, *, conn: sqlite3.Connection | None = None
    ) -> list[RestoreEntry]:
        rows = self._conn(conn).execute(
            "SELECT entry_id, pin_id, snapshot_id, relative_path, "
            "expected_sha1, expected_size, state, updated_at_ns "
            "FROM restore_entries WHERE pin_id = ? ORDER BY entry_id",
            (pin_id,),
        ).fetchall()
        return [_restore_entry(row) for row in rows]

    # ------------------------------------------------------------------
    # Repository configuration (JSON)
    # ------------------------------------------------------------------
    def get_config(
        self, key: str, default: Any = None, *, conn: sqlite3.Connection | None = None,
        strict: bool = False,
    ) -> Any:
        row = self._conn(conn).execute(
            'SELECT value_json FROM repository_config '
            'WHERE repo_id = ? AND "key" = ?',
            (self.repo_id, key),
        ).fetchone()
        if row is None:
            return default
        try:
            return json.loads(row[0])
        except (TypeError, ValueError) as exc:
            if strict:
                raise ValidationError(f"repository configuration {key!r} is malformed") from exc
            return default

    def set_config(
        self,
        key: str,
        value: Any,
        *,
        conn: sqlite3.Connection | None = None,
    ) -> None:
        if not isinstance(key, str) or not key:
            raise ValidationError("config key must be a non-empty string")
        encoded = json.dumps(
            value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        )
        with self._write_conn(conn) as c:
            c.execute(
                'INSERT INTO repository_config(repo_id, "key", value_json) '
                "VALUES(?,?,?) "
                'ON CONFLICT(repo_id, "key") DO UPDATE SET '
                "value_json = excluded.value_json",
                (self.repo_id, key, encoded),
            )

    def all_config(self) -> dict[str, Any]:
        rows = self.db.connection.execute(
            'SELECT "key", value_json FROM repository_config WHERE repo_id = ? '
            'ORDER BY "key"',
            (self.repo_id,),
        ).fetchall()
        result: dict[str, Any] = {}
        for row in rows:
            try:
                result[str(row[0])] = json.loads(row[1])
            except (TypeError, ValueError):
                result[str(row[0])] = None
        return result

    def max_remote_snapshots(self) -> int | None:
        value = self.get_config("max_remote_snapshots")
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise ConfigError("max_remote_snapshots must be a positive integer")
        return value

    def set_max_remote_snapshots(
        self, value: int | None, *, conn: sqlite3.Connection | None = None
    ) -> None:
        if value is not None and (
            isinstance(value, bool) or not isinstance(value, int) or value <= 0
        ):
            raise ConfigError("max_remote_snapshots must be a positive integer")
        self.set_config("max_remote_snapshots", value, conn=conn)

    def schedule_cron(self) -> str | None:
        value = self.get_config("schedule_cron")
        if value is None:
            return None
        if not isinstance(value, str):
            raise ConfigError("schedule_cron must be a string")
        return value

    def set_schedule_cron(
        self, value: str, *, conn: sqlite3.Connection | None = None
    ) -> None:
        if not isinstance(value, str) or not value.strip():
            raise ConfigError("schedule_cron must be a non-empty string")
        self.set_config("schedule_cron", value, conn=conn)

    def schedule_utc_offset_minutes(self) -> int | None:
        value = self.get_config("schedule_utc_offset_minutes")
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, int):
            raise ConfigError("schedule_utc_offset_minutes must be an integer")
        return value

    def set_schedule_utc_offset_minutes(
        self, value: int, *, conn: sqlite3.Connection | None = None
    ) -> None:
        if isinstance(value, bool) or not isinstance(value, int):
            raise ConfigError("schedule_utc_offset_minutes must be an integer")
        self.set_config("schedule_utc_offset_minutes", value, conn=conn)

    def upload_queue_max_items(self) -> int | None:
        value = self.get_config("upload_queue_max_items")
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise ConfigError("upload_queue_max_items must be a positive integer")
        return value

    def set_upload_queue_max_items(
        self, value: int, *, conn: sqlite3.Connection | None = None
    ) -> None:
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise ConfigError("upload_queue_max_items must be a positive integer")
        self.set_config("upload_queue_max_items", value, conn=conn)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------
    def _update_row(
        self,
        table: str,
        key_column: str,
        key: str,
        allowed: set[str],
        fields: dict[str, Any],
        *,
        conn: sqlite3.Connection | None,
    ) -> None:
        unknown = set(fields) - allowed
        if unknown:
            raise ValidationError(
                f"unknown {table} fields: {sorted(unknown)}"
            )
        if not fields:
            return
        # Column names come from the fixed ``allowed`` set above, never from
        # caller-controlled SQL.
        assignments = ", ".join(f'"{name}" = ?' for name in fields)
        values = list(fields.values())
        with self._write_conn(conn) as c:
            cursor = c.execute(
                f"UPDATE {table} SET {assignments} WHERE {key_column} = ?",
                (*values, key),
            )
            if cursor.rowcount == 0:
                raise NotFoundError(f"{table} row not found: {key}")

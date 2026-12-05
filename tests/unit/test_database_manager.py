"""Connection, backup, atomic-switch and write-queue tests."""

from __future__ import annotations

import json
import os
import sqlite3
import threading
from pathlib import Path

import pytest

from app.database.manager import (
    BackupResult,
    Database,
    WriteQueue,
    prepare_candidate_index,
)
from app.database.schema import SCHEMA_VERSION
from app.errors import (
    ConflictError,
    NotFoundError,
    SchemaVersionError,
)
from app.errors import (
    IntegrityError as AppIntegrityError,
)


def _make_db(tmp_path: Path) -> Database:
    database = Database(tmp_path / "index.db")
    database.ensure_schema()
    database.initialize_index(repo_id="repo-a")
    return database


def test_pragmas_and_schema(tmp_path: Path):
    database = _make_db(tmp_path)
    try:
        assert database.path.is_absolute()
        assert database.schema_version == SCHEMA_VERSION
        assert database.query_one("PRAGMA journal_mode")[0].lower() == "wal"
        assert database.query_one("PRAGMA synchronous")[0] == 2  # FULL
        assert database.query_one("PRAGMA foreign_keys")[0] == 1
        assert database.query_one("PRAGMA temp_store")[0] == 2  # MEMORY
        assert database.query_one("PRAGMA cache_size")[0] == -262144
        assert database.integrity_check() == ["ok"]
        assert database.integrity_check(full=True) == ["ok"]
        assert len(database.wal_checkpoint("PASSIVE")) == 3
    finally:
        database.close()


def test_initialize_index_idempotent_and_conflict(tmp_path: Path):
    database = Database(tmp_path / "index.db")
    try:
        first = database.initialize_index(
            repo_id="repo-a",
            source_dataset_guid="pool/ds",
            generation=3,
            commit_id="c1",
            baseline_snapshot_id="s1",
        )
        assert first["repo_id"] == "repo-a"
        assert first["generation"] == 3
        assert first["schema_version"] == SCHEMA_VERSION

        second = database.initialize_index(repo_id="repo-a")
        assert second["generation"] == 3
        assert second["commit_id"] == "c1"

        with pytest.raises(ConflictError):
            database.initialize_index(repo_id="repo-b")
        assert database.query_one("SELECT COUNT(*) FROM index_meta")[0] == 1
    finally:
        database.close()


def test_transaction_commit_and_rollback(tmp_path: Path):
    database = _make_db(tmp_path)
    try:
        with database.transaction() as conn:
            conn.execute("INSERT INTO paths(relative_path) VALUES(?)", (b"/committed",))
        assert database.query_one(
            "SELECT COUNT(*) FROM paths WHERE relative_path = ?", (b"/committed",)
        )[0] == 1

        with pytest.raises(RuntimeError), database.transaction() as conn:
            conn.execute(
                "INSERT INTO paths(relative_path) VALUES(?)", (b"/rolled-back",)
            )
            raise RuntimeError("boom")
        assert database.query_one(
            "SELECT COUNT(*) FROM paths WHERE relative_path = ?", (b"/rolled-back",)
        )[0] == 0

        with database.transaction() as conn:
            conn.execute("INSERT INTO paths(relative_path) VALUES(?)", (b"/outer",))
            with database.transaction() as nested:
                assert nested is conn
                nested.execute(
                    "INSERT INTO paths(relative_path) VALUES(?)", (b"/nested",)
                )
        assert database.query_one("SELECT COUNT(*) FROM paths")[0] == 3
    finally:
        database.close()


def test_query_helpers_require_readwrite(tmp_path: Path):
    database = _make_db(tmp_path)
    path = database.path
    database.execute("INSERT INTO paths(relative_path) VALUES(?)", (b"/x",))
    database.close()

    readonly = Database(path, readonly=True, create=False)
    try:
        assert readonly.readonly is True
        assert readonly.schema_version == SCHEMA_VERSION
        assert readonly.connection.execute(
            "SELECT COUNT(*) FROM paths"
        ).fetchone()[0] == 1
        with pytest.raises(RuntimeError):
            readonly.execute("INSERT INTO paths(relative_path) VALUES(?)", (b"/y",))
        with pytest.raises(RuntimeError), readonly.transaction():
            pass
        # A read-only connection may still use connection-local TEMP tables.
        with readonly.read_connection() as conn:
            conn.execute("CREATE TEMP TABLE t(x)")
            conn.execute("INSERT INTO t VALUES(1)")
            assert conn.execute("SELECT x FROM t").fetchone()[0] == 1
    finally:
        readonly.close()

    with pytest.raises(NotFoundError):
        Database(tmp_path / "missing.db", readonly=True)
    with pytest.raises(NotFoundError):
        Database(tmp_path / "missing2.db", create=False)


def test_read_connection_is_a_fresh_closed_connection(tmp_path: Path):
    database = _make_db(tmp_path)
    try:
        with database.read_connection() as conn:
            assert conn is not database.connection
            assert conn.execute("PRAGMA query_only").fetchone()[0] == 0
            assert conn.execute("SELECT COUNT(*) FROM index_meta").fetchone()[0] == 1
        with pytest.raises(sqlite3.ProgrammingError):
            conn.execute("SELECT 1")
    finally:
        database.close()


def test_backup_to_creates_verified_copy(tmp_path: Path):
    database = _make_db(tmp_path)
    try:
        database.executemany(
            "INSERT INTO paths(relative_path) VALUES(?)",
            [(f"/file-{index}".encode(),) for index in range(100)],
        )
        progress: list[tuple[int, int]] = []
        target = tmp_path / "backup.db"
        result = database.backup_to(
            target, chunk_pages=16, progress=lambda done, total: progress.append((done, total))
        )
        assert isinstance(result, BackupResult)
        assert result.path == target.resolve()
        assert result.size_bytes > 0
        assert result.pages >= 1
        assert target.is_file()
        assert progress
        assert progress[-1][1] >= progress[-1][0] >= 1

        with sqlite3.connect(target) as conn:
            assert conn.execute("PRAGMA quick_check").fetchone()[0] == "ok"
            assert conn.execute("SELECT COUNT(*) FROM paths").fetchone()[0] == 100
        # The source remains usable after taking the backup.
        assert database.query_one("SELECT COUNT(*) FROM paths")[0] == 100
    finally:
        database.close()


def test_atomic_switch_success(tmp_path: Path):
    database = _make_db(tmp_path)
    try:
        database.execute("INSERT INTO paths(relative_path) VALUES(?)", (b"/old",))
        candidate_path = tmp_path / "candidate.db"
        candidate = prepare_candidate_index(candidate_path)
        try:
            candidate.initialize_index(repo_id="repo-a")
            candidate.execute("INSERT INTO paths(relative_path) VALUES(?)", (b"/new",))
        finally:
            candidate.close()

        intent_path = tmp_path / "switch-intent.json"
        previous = database.atomic_switch_to(candidate_path, intent_path=intent_path)

        assert previous == tmp_path / "index.db.prev"
        assert previous is not None and previous.is_file()
        assert not candidate_path.exists()
        assert database.query_one("SELECT COUNT(*) FROM paths")[0] == 1
        assert database.query_one("SELECT relative_path FROM paths")[0] == b"/new"
        assert database.schema_version == SCHEMA_VERSION

        intent = json.loads(intent_path.read_text(encoding="utf-8"))
        assert intent["operation"] == "atomic_switch"
        assert intent["target"] == str(database.path)
        assert intent["schema_version"] == SCHEMA_VERSION

        with sqlite3.connect(previous) as old:
            assert old.execute("SELECT relative_path FROM paths").fetchone()[0] == b"/old"
    finally:
        database.close()


def test_atomic_switch_refuses_invalid_candidates(tmp_path: Path):
    database = _make_db(tmp_path)
    try:
        database.execute("INSERT INTO paths(relative_path) VALUES(?)", (b"/keep",))
        garbage = tmp_path / "garbage.db"
        garbage.write_bytes(b"this is definitely not a sqlite database" * 100)
        with pytest.raises(AppIntegrityError):
            database.atomic_switch_to(garbage)
        assert database.query_one("SELECT relative_path FROM paths")[0] == b"/keep"

        wrong_version = prepare_candidate_index(tmp_path / "wrong-version.db")
        try:
            wrong_version.execute(f"PRAGMA user_version = {SCHEMA_VERSION + 1}")
        finally:
            wrong_version.close()
        with pytest.raises(SchemaVersionError):
            database.atomic_switch_to(tmp_path / "wrong-version.db")
        assert database.query_one("SELECT COUNT(*) FROM paths")[0] == 1

        with pytest.raises(NotFoundError):
            database.atomic_switch_to(tmp_path / "absent.db")
    finally:
        database.close()


def test_atomic_switch_rolls_back_on_rename_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    database = _make_db(tmp_path)
    candidate_path = tmp_path / "candidate.db"
    intent_path = tmp_path / "switch-intent.json"
    try:
        database.execute("INSERT INTO paths(relative_path) VALUES(?)", (b"/keep",))
        candidate = prepare_candidate_index(candidate_path)
        try:
            candidate.initialize_index(repo_id="repo-a")
            candidate.execute("INSERT INTO paths(relative_path) VALUES(?)", (b"/swap",))
        finally:
            candidate.close()

        real_replace = os.replace
        calls: list[tuple[os.PathLike[str], os.PathLike[str]]] = []
        switch_failed = False

        def flaky_replace(source, target):
            nonlocal switch_failed
            calls.append((source, target))
            if (
                os.path.abspath(source) == str(candidate_path)
                and os.path.abspath(target) == str(database.path)
            ):
                switch_failed = True
                raise OSError("simulated rename failure")
            return real_replace(source, target)

        monkeypatch.setattr("app.database.manager.os.replace", flaky_replace)
        with pytest.raises(OSError, match="simulated"):
            database.atomic_switch_to(candidate_path, intent_path=intent_path)
        assert switch_failed is True
        assert intent_path.is_file()

        # The previous database is back in place and the connection was reopened.
        assert database.query_one("SELECT relative_path FROM paths")[0] == b"/keep"
        assert database.query_one("SELECT COUNT(*) FROM paths")[0] == 1
        assert candidate_path.is_file()
        assert not (tmp_path / "index.db.prev").exists()
    finally:
        database.close()


def test_write_queue_serializes_and_commits(tmp_path: Path):
    database = _make_db(tmp_path)
    queue = WriteQueue(database, max_pending=8)
    try:
        def insert(index: int):
            def run(conn: sqlite3.Connection) -> int:
                assert conn.in_transaction
                conn.execute(
                    "INSERT INTO paths(relative_path) VALUES(?)",
                    (f"/q-{index}".encode(),),
                )
                return index

            return run

        futures = [queue.submit(insert(index)) for index in range(50)]
        results = [future.result(timeout=10) for future in futures]
        assert results == list(range(50))
        assert database.query_one("SELECT COUNT(*) FROM paths")[0] == 50
        assert queue.alive is True
    finally:
        queue.close()
        database.close()
    assert queue.closed is True
    assert queue.alive is False


def test_write_queue_rollback_and_exception_propagation(tmp_path: Path):
    database = _make_db(tmp_path)
    queue = WriteQueue(database)
    try:
        def fail(conn: sqlite3.Connection) -> None:
            conn.execute("INSERT INTO paths(relative_path) VALUES(?)", (b"/bad",))
            raise ValueError("boom")

        future = queue.submit(fail)
        with pytest.raises(ValueError, match="boom"):
            future.result(timeout=10)
        assert database.query_one("SELECT COUNT(*) FROM paths")[0] == 0

        inserted = queue.submit(
            lambda conn: conn.execute(
                "INSERT INTO paths(relative_path) VALUES(?)", (b"/good",)
            ).lastrowid
        ).result(timeout=10)
        assert inserted == 1
        assert database.query_one("SELECT relative_path FROM paths")[0] == b"/good"
    finally:
        queue.close()
        database.close()


def test_write_queue_backpressure(tmp_path: Path):
    database = _make_db(tmp_path)
    queue = WriteQueue(database, max_pending=1)
    started = threading.Event()
    release = threading.Event()
    try:
        def blocking(conn: sqlite3.Connection) -> str:
            started.set()
            assert release.wait(10)
            return "done"

        first = queue.submit(blocking)
        assert started.wait(10)
        second = queue.submit(lambda conn: "second")
        assert queue.pending == 1
        with pytest.raises(TimeoutError):
            queue.submit(lambda conn: "third", timeout=0.05)
        release.set()
        assert first.result(timeout=10) == "done"
        assert second.result(timeout=10) == "second"
    finally:
        release.set()
        queue.close()
        database.close()


def test_write_queue_drain_and_close(tmp_path: Path):
    database = _make_db(tmp_path)
    queue = WriteQueue(database)
    try:
        futures = [
            queue.submit(
                lambda conn, value=value: conn.execute(
                    "INSERT INTO paths(relative_path) VALUES(?)",
                    (f"/drain-{value}".encode(),),
                ).lastrowid
            )
            for value in range(10)
        ]
    finally:
        queue.close(drain=True)
    assert all(future.result(timeout=5) is not None for future in futures)
    assert database.query_one("SELECT COUNT(*) FROM paths")[0] == 10
    with pytest.raises(RuntimeError):
        queue.submit(lambda conn: None)

    # A non-draining close still stops a queue that has no work in flight.
    queue2 = WriteQueue(database, max_pending=1)
    assert queue2.submit(lambda conn: 1).result(timeout=5) == 1
    queue2.close(drain=False)
    assert queue2.alive is False
    with pytest.raises(RuntimeError):
        queue2.submit(lambda conn: None)
    database.close()


def test_concurrent_read_while_writer_transaction_open(tmp_path: Path):
    database = _make_db(tmp_path)
    queue = WriteQueue(database)
    started = threading.Event()
    proceed = threading.Event()
    try:
        def bulk(conn: sqlite3.Connection) -> int:
            started.set()
            assert proceed.wait(10)
            conn.executemany(
                "INSERT INTO paths(relative_path) VALUES(?)",
                [(f"/read-{index}".encode(),) for index in range(1000)],
            )
            return 1000

        future = queue.submit(bulk)
        assert started.wait(10)
        # The writer holds an uncommitted transaction; a reader on another
        # connection sees the previous committed state and is not blocked.
        with database.read_connection() as reader:
            assert reader.execute("SELECT COUNT(*) FROM paths").fetchone()[0] == 0
        proceed.set()
        assert future.result(timeout=10) == 1000
        with database.read_connection() as reader:
            assert reader.execute("SELECT COUNT(*) FROM paths").fetchone()[0] == 1000
    finally:
        proceed.set()
        queue.close()
        database.close()


def test_vacuum_and_optimize(tmp_path: Path):
    database = _make_db(tmp_path)
    try:
        database.execute("INSERT INTO paths(relative_path) VALUES(?)", (b"/vac",))
        database.optimize()
        database.vacuum()
        assert database.integrity_check() == ["ok"]
    finally:
        database.close()

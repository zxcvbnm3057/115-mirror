"""Schema, migration and constraint tests for the SQLite index."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from app.database.schema import (
    DB_FORMAT_VERSION,
    DDL,
    MIGRATIONS,
    SCHEMA_TABLES,
    SCHEMA_VERSION,
    AclType,
    EntryType,
    ObjectKind,
    Op,
    SnapshotType,
    apply_migrations,
    create_scan_current,
    current_schema_version,
    drop_scan_current,
)
from app.errors import SchemaVersionError


def _connect(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def test_schema_and_format_versions():
    assert SCHEMA_VERSION == 2
    assert DB_FORMAT_VERSION == 1
    assert [migration.version for migration in MIGRATIONS] == [1, 2]
    assert MIGRATIONS[0].statements == DDL
    assert len(DDL) > len(SCHEMA_TABLES)


def test_fresh_schema_creation_and_metadata(tmp_path: Path):
    conn = _connect(tmp_path / "index.db")
    try:
        assert current_schema_version(conn) == 0
        assert apply_migrations(conn) == SCHEMA_VERSION
        assert current_schema_version(conn) == SCHEMA_VERSION

        tables = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            )
        }
        assert set(SCHEMA_TABLES) <= tables

        indexes = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index'"
            )
        }
        assert "idx_snapshots_commit_order" in indexes
        assert "idx_snapshot_entries_snapshot" in indexes
        assert "idx_content_segments_object_content" in indexes
        assert "idx_objects_remote_file" in indexes
        assert "idx_gc_candidates_state" in indexes
        assert "idx_tasks_status" in indexes
        assert "idx_catalog_commits_generation" in indexes
        assert "idx_restore_entries_pin" in indexes
        assert "idx_files_entry_version" in indexes
    finally:
        conn.close()


def test_migration_is_idempotent(tmp_path: Path):
    conn = _connect(tmp_path / "index.db")
    try:
        apply_migrations(conn)
        before = conn.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'"
        ).fetchone()[0]
        assert apply_migrations(conn) == SCHEMA_VERSION
        after = conn.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'"
        ).fetchone()[0]
        assert before == after
        assert current_schema_version(conn) == SCHEMA_VERSION
    finally:
        conn.close()


def test_newer_schema_version_is_rejected(tmp_path: Path):
    conn = _connect(tmp_path / "index.db")
    try:
        conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION + 1}")
        with pytest.raises(SchemaVersionError) as excinfo:
            apply_migrations(conn)
        assert excinfo.value.details["database_version"] == SCHEMA_VERSION + 1
        assert current_schema_version(conn) == SCHEMA_VERSION + 1
    finally:
        conn.close()


@pytest.mark.parametrize(
    ("table", "required_columns"),
    [
        (
            "index_meta",
            {
                "repo_id",
                "schema_version",
                "generation",
                "commit_id",
                "source_dataset_guid",
                "baseline_snapshot_id",
            },
        ),
        (
            "snapshots",
            {
                "snapshot_id",
                "commit_order",
                "source_snapshot_guid",
                "source_created_at_ns",
                "parent_snapshot_id",
                "snapshot_type",
                "manifest_root_object_id",
            },
        ),
        (
            "entry_versions",
            {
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
            },
        ),
        (
            "snapshot_entries",
            {"snapshot_id", "path_id", "op", "entry_version_id"},
        ),
        (
            "content_segments",
            {
                "content_id",
                "segment_no",
                "object_id",
                "file_cipher_offset",
                "object_offset",
                "segment_length",
            },
        ),
        (
            "objects",
            {
                "object_id",
                "object_kind",
                "layout_version",
                "remote_parent_id",
                "remote_file_id",
                "remote_name",
                "pick_code",
                "ciphertext_size",
                "ciphertext_sha1",
                "verified_at_ns",
            },
        ),
        (
            "gc_candidates",
            {
                "object_id",
                "remote_file_id",
                "remote_parent_id",
                "reason",
                "state",
                "discovered_at_ns",
                "attempts",
                "next_attempt_ns",
                "last_error",
                "confirmed_at_ns",
            },
        ),
    ],
)
def test_required_columns(tmp_path: Path, table: str, required_columns: set[str]):
    conn = _connect(tmp_path / "index.db")
    try:
        apply_migrations(conn)
        columns = {
            row[1] for row in conn.execute(f"PRAGMA table_info({table})")
        }
        assert required_columns <= columns
    finally:
        conn.close()


def test_foreign_keys_and_cascade_rules(tmp_path: Path):
    conn = _connect(tmp_path / "index.db")
    try:
        apply_migrations(conn)

        def fk_map(table: str) -> dict[str, tuple[str, str]]:
            result = {}
            for row in conn.execute(f"PRAGMA foreign_key_list({table})"):
                # id, seq, table, from, to, on_update, on_delete, match
                result[row[3]] = (row[2], row[6])
            return result

        assert fk_map("snapshot_entries")["snapshot_id"] == (
            "snapshots",
            "CASCADE",
        )
        assert fk_map("snapshot_entries")["path_id"][0] == "paths"
        assert fk_map("files")["path_id"][0] == "paths"
        assert fk_map("files")["entry_version_id"][0] == "entry_versions"
        assert fk_map("content_segments")["content_id"] == (
            "file_contents",
            "CASCADE",
        )
        assert fk_map("content_segments")["object_id"][0] == "objects"
        assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    finally:
        conn.close()


def test_enum_constants_match_checks():
    assert EntryType.FILE == "FILE"
    assert EntryType.DIRECTORY == "DIRECTORY"
    assert EntryType.SYMLINK == "SYMLINK"
    assert AclType.NONE == "NONE"
    assert SnapshotType.BASE == "BASE"
    assert Op.UPSERT == "UPSERT"
    assert ObjectKind.DATABASE_BACKUP == "DATABASE_BACKUP"


def test_check_constraints_are_enforced(tmp_path: Path):
    conn = _connect(tmp_path / "index.db")
    try:
        apply_migrations(conn)
        conn.execute("INSERT INTO paths(relative_path) VALUES(?)", (b"/a",))
        path_id = conn.execute("SELECT path_id FROM paths").fetchone()[0]
        conn.execute("INSERT INTO paths(relative_path) VALUES(?)", (b"/b",))
        other_path_id = conn.execute(
            "SELECT path_id FROM paths WHERE relative_path = ?", (b"/b",)
        ).fetchone()[0]

        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO entry_versions(entry_version_id, path_id, entry_type, "
                "mode, uid, gid) VALUES('bad', ?, 'SPECIAL', 0, 0, 0)",
                (path_id,),
            )

        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO entry_versions(entry_version_id, path_id, entry_type, "
                "mode, uid, gid, acl_type) VALUES('badacl', ?, 'FILE', 0, 0, 0, "
                "'WINDOWS')",
                (path_id,),
            )

        conn.execute(
            "INSERT INTO entry_versions(entry_version_id, path_id, entry_type, "
            "mode, uid, gid) VALUES('ev', ?, 'FILE', ?, 0, 0)",
            (path_id, 0o644),
        )

        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO snapshots(snapshot_id, commit_order, "
                "source_snapshot_guid, source_created_at_ns, snapshot_type) "
                "VALUES('s', 1, 'g', 0, 'DELTA')"
            )

        conn.execute(
            "INSERT INTO snapshots(snapshot_id, commit_order, "
            "source_snapshot_guid, source_created_at_ns, snapshot_type) "
            "VALUES('s', 1, 'g', 0, 'BASE')"
        )

        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO snapshot_entries(snapshot_id, path_id, op) "
                "VALUES('s', ?, 'UPSERT')",
                (path_id,),
            )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO snapshot_entries(snapshot_id, path_id, op, "
                "entry_version_id) VALUES('s', ?, 'DELETE', 'ev')",
                (path_id,),
            )

        conn.execute(
            "INSERT INTO snapshot_entries(snapshot_id, path_id, op, "
            "entry_version_id) VALUES('s', ?, 'UPSERT', 'ev')",
            (path_id,),
        )
        conn.execute(
            "INSERT INTO snapshot_entries(snapshot_id, path_id, op) "
            "VALUES('s', ?, 'DELETE')",
            (other_path_id,),
        )
        with pytest.raises(sqlite3.IntegrityError):
            # The snapshot_entries primary key is (snapshot_id, path_id).
            conn.execute(
                "INSERT INTO snapshot_entries(snapshot_id, path_id, op) "
                "VALUES('s', ?, 'DELETE')",
                (other_path_id,),
            )
    finally:
        conn.close()


def test_deleting_snapshot_cascades_entries(tmp_path: Path):
    conn = _connect(tmp_path / "index.db")
    try:
        apply_migrations(conn)
        conn.execute("INSERT INTO paths(relative_path) VALUES(?)", (b"/a",))
        path_id = conn.execute("SELECT path_id FROM paths").fetchone()[0]
        conn.execute(
            "INSERT INTO entry_versions(entry_version_id, path_id, entry_type, "
            "mode, uid, gid) VALUES('ev', ?, 'FILE', 0, 0, 0)",
            (path_id,),
        )
        conn.execute(
            "INSERT INTO snapshots(snapshot_id, commit_order, "
            "source_snapshot_guid, source_created_at_ns, snapshot_type) "
            "VALUES('s', 1, 'g', 0, 'BASE')"
        )
        conn.execute(
            "INSERT INTO snapshot_entries(snapshot_id, path_id, op, "
            "entry_version_id) VALUES('s', ?, 'UPSERT', 'ev')",
            (path_id,),
        )
        conn.execute("DELETE FROM snapshots WHERE snapshot_id = 's'")
        assert conn.execute("SELECT COUNT(*) FROM snapshot_entries").fetchone()[0] == 0
        # Entry versions and paths are history and are intentionally retained.
        assert conn.execute("SELECT COUNT(*) FROM entry_versions").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM paths").fetchone()[0] == 1
    finally:
        conn.close()


def test_scan_current_helpers(tmp_path: Path):
    conn = _connect(tmp_path / "index.db")
    try:
        apply_migrations(conn)
        create_scan_current(conn)
        assert conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='scan_current'"
        ).fetchone()
        conn.execute(
            "INSERT INTO scan_current(task_id, relative_path, entry_type, size, "
            "plaintext_sha1, plaintext_blake3) "
            "VALUES('t', ?, 'FILE', 3, 'sha1', 'b3')",
            (b"/a",),
        )
        assert conn.execute("SELECT COUNT(*) FROM scan_current").fetchone()[0] == 1
        create_scan_current(conn, replace=True)
        assert conn.execute("SELECT COUNT(*) FROM scan_current").fetchone()[0] == 0
        drop_scan_current(conn)
        assert conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='scan_current'"
        ).fetchone() is None
    finally:
        conn.close()

#!/usr/bin/env python3
"""Synthetic SQLite/index benchmark (no 115/ZFS I/O).

This is a repeatable capacity check for the local index path.  It does not
replace a real million-file NAS scan or 115 quota test.
"""

from __future__ import annotations

import argparse
import json
import statistics
import tempfile
import time
from pathlib import Path

from app.database.index import EntryVersion, IndexStore, SnapshotRecord
from app.database.manager import Database


def run(files: int, delta: int) -> dict:
    with tempfile.TemporaryDirectory(prefix="nasb-bench-") as tmp:
        db_path = Path(tmp) / "index.sqlite"
        db = Database(db_path)
        db.ensure_schema()
        index = IndexStore(db, "bench")
        index.initialize(source_dataset_guid="bench-guid")
        started = time.perf_counter()
        all_paths = [
            f"/dir-{number % 1000:04d}/file-{number:08d}.bin".encode()
            for number in range(files)
        ]
        path_ids = {}
        for start in range(0, len(all_paths), 5000):
            path_ids.update(index.get_or_create_paths(all_paths[start:start + 5000]))
        versions = []
        entries = []
        for number, path in enumerate(all_paths):
            path_id = path_ids[path]
            version = EntryVersion(
                entry_version_id=f"v{number}",
                path_id=path_id,
                entry_type="FILE",
                mode=0o644,
                uid=1000,
                gid=1000,
                mtime_ns=number,
            )
            versions.append(version)
            entries.append((path, "UPSERT", version.entry_version_id))
            if len(versions) >= 2000:
                index.insert_entry_versions(versions)
                versions.clear()
        if versions:
            index.insert_entry_versions(versions)
        index.insert_snapshot(
            SnapshotRecord(
                snapshot_id="base",
                commit_order=1,
                source_snapshot_guid="g",
                source_created_at_ns=1,
                parent_snapshot_id=None,
                snapshot_type="BASE",
            ),
            entries,
            batch_size=5000,
        )
        index.refresh_files()
        insert_seconds = time.perf_counter() - started

        view_started = time.perf_counter()
        count = sum(1 for _ in index.view_entries("base"))
        view_seconds = time.perf_counter() - view_started

        query_started = time.perf_counter()
        prefix_count = len(list(index.view_entries("base", prefix=b"/dir-0001")))
        prefix_seconds = time.perf_counter() - query_started

        delta_started = time.perf_counter()
        delta_versions = []
        delta_entries = []
        for number in range(min(delta, files)):
            path = f"/dir-{number % 1000:04d}/file-{number:08d}.bin".encode()
            path_id = index.get_or_create_path(path)
            version = EntryVersion(
                entry_version_id=f"d{number}",
                path_id=path_id,
                entry_type="FILE",
                mode=0o600,
                uid=1000,
                gid=1000,
                mtime_ns=number + 1,
            )
            delta_versions.append(version)
            delta_entries.append((path, "UPSERT", version.entry_version_id))
        index.insert_entry_versions(delta_versions)
        index.insert_snapshot(
            SnapshotRecord(
                snapshot_id="delta",
                commit_order=2,
                source_snapshot_guid="g",
                source_created_at_ns=2,
                parent_snapshot_id="base",
                snapshot_type="INCREMENTAL",
            ),
            delta_entries,
            batch_size=5000,
        )
        delta_seconds = time.perf_counter() - delta_started
        stats = index.stats()
        size_bytes = db_path.stat().st_size
        db.close()
        return {
            "files": files,
            "delta": len(delta_entries),
            "insert_seconds": round(insert_seconds, 3),
            "view_seconds": round(view_seconds, 3),
            "view_entries": count,
            "prefix_seconds": round(prefix_seconds, 3),
            "prefix_entries": prefix_count,
            "delta_seconds": round(delta_seconds, 3),
            "db_bytes": size_bytes,
            "db_mib": round(size_bytes / (1024 * 1024), 3),
            "stats": {
                "paths": stats.path_count,
                "versions": stats.entry_version_count,
                "snapshots": stats.snapshot_count,
            },
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--files", type=int, default=100_000)
    parser.add_argument("--delta", type=int, default=1_000)
    args = parser.parse_args()
    print(json.dumps(run(args.files, args.delta), indent=2, sort_keys=True))

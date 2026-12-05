#!/usr/bin/env python3
"""Full delivery test: real host ZFS + real 115 upload/download/restore.

Run inside the dedicated test container:
  NASB_ZFS_SSH_TEST=1 python scripts/full_zfs_delivery_test.py
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import shutil
import tempfile
import time
import uuid
from dataclasses import replace
from pathlib import Path

os.environ["NASB_ZFS_SSH_TEST"] = "1"

from app.backup.engine import BackupExecutor
from app.cloud115.api import Open115Client
from app.cloud115.download import DownloadManager
from app.cloud115.storage import Cloud115ObjectStorage
from app.cloud115.token import TokenManager
from app.cloud115.upload import UploadManager
from app.config import RetentionSettings, ZfsSettings, load_settings
from app.database.index import IndexStore
from app.database.ledger import LedgerStore
from app.database.manager import Database
from app.restore.engine import RestoreExecutor
from app.snapshot.layout import RemoteLayout
from app.snapshot.stream import derive_repo_key
from app.snapshot.zfs import ZfsAdapter


def cleanup_folder(client: Open115Client, folder_id: str, parent_id: str = "0") -> None:
    try:
        children = list(client.iter_folder(folder_id))
    except Exception:
        return
    for child in children:
        if child.is_folder:
            cleanup_folder(client, child.file_id, folder_id)
    for child in children:
        with contextlib.suppress(Exception):
            client.delete_files(folder_id, [child.file_id])
    with contextlib.suppress(Exception):
        client.delete_files(parent_id, [folder_id])


def main() -> int:
    base = load_settings()
    token_file = Path("/work/data/secrets/115-tokens.json")
    if not token_file.exists():
        raise SystemExit(f"missing real 115 token file: {token_file}")
    cloud = replace(base.cloud115, token_file=token_file)
    tokens = TokenManager(cloud)
    client = Open115Client(cloud, tokens=tokens)
    uploader = UploadManager(client, settings=cloud)
    downloader = DownloadManager(client, settings=cloud)
    storage = Cloud115ObjectStorage(client, uploader, downloader, settings=cloud)
    root = client.folder_add("0", "nasbackup-delivery-" + uuid.uuid4().hex[:8])
    temp = Path(tempfile.mkdtemp(prefix="nasb-delivery-", dir="/tmp"))
    db_path = temp / "index.sqlite"
    db = Database(db_path)
    db.ensure_schema()
    ledger_db = Database(temp / "index.ledger.sqlite")
    ledger_db.ensure_schema()
    ledger = LedgerStore(ledger_db, "delivery")
    key = derive_repo_key(b"d" * 32, "delivery")
    source_root = Path("/data")
    source_subdir = "delivery-src"
    source = source_root / source_subdir
    restore_root = Path("/backup") / f"delivery-restore-{uuid.uuid4().hex[:8]}"
    adapter: ZfsAdapter | None = None
    outcome = None
    try:
        zfs_settings = ZfsSettings(
            dataset="dockerpool/data",
            binary="/home/zfsadmin/bin/zfs",
            snapshot_prefix="s115delivery",
            hold_tag="nasb-delivery",
            mount_root=Path("/snapview"),
            ssh_target="zfsadmin@192.168.137.50",
            ssh_port=22,
            ssh_identity_file=Path("/work/.zfsbox/data/keys/zfsadmin_ed25519"),
            ssh_strict_host_key=False,
            command_timeout_seconds=60,
        )
        adapter = ZfsAdapter(zfs_settings)
        environment = adapter.check_environment()
        if not environment.ok:
            raise RuntimeError(f"ZFS environment is not ready: {environment.problems}")
        dataset_guid = adapter.dataset_guid()
        index = IndexStore(db, "delivery")
        index.initialize(source_dataset_guid=dataset_guid)
        layout = RemoteLayout.ensure(
            storage=storage, ledger=ledger, repo_id="delivery", root_id=root.file_id
        )
        shutil.rmtree(source, ignore_errors=True)
        source.mkdir(parents=True, exist_ok=True)
        (source / "a.txt").write_bytes(b"alpha-v1")
        (source / "empty").write_bytes(b"")
        (source / "dir").mkdir()
        (source / "dir" / "nested.txt").write_bytes(b"nested")
        (source / "sp ace.txt").write_bytes(b"space")
        (source / os.fsdecode(b"bad-\xff")).write_bytes(b"nonutf8")
        os.symlink("a.txt", source / "link")

        settings = replace(
            base,
            zfs=zfs_settings,
            retention=RetentionSettings(
                rollback_window_seconds=0,
                gc_isolation_seconds=0,
                delete_confirm_interval_seconds=0,
                delete_confirm_budget_seconds=5,
            ),
        )
        def make_executor() -> BackupExecutor:
            return BackupExecutor(
                repo_id="delivery",
                dataset="dockerpool/data",
                source_subdir=source_subdir,
                database=db,
                index=index,
                ledger=ledger,
                layout=layout,
                storage=storage,
                zfs=adapter,
                settings=settings,
                repo_key=key,
                work_dir=temp / "work",
            )

        outcome = make_executor().run()
        snapshot1 = index.latest_snapshot()
        if snapshot1 is None:
            raise RuntimeError("first backup produced no snapshot")
        view = {entry.path: entry.version for entry in index.view_entries(snapshot1.snapshot_id)}
        assert b"/a.txt" in view and b"/empty" in view and b"/link" in view
        assert view[b"/empty"].content_id is None

        report = RestoreExecutor(
            index=index, storage=storage, repository_key=key,
            target_root=restore_root,
        ).restore(snapshot1.snapshot_id)
        if report.failures:
            raise RuntimeError(f"restore failures: {report.failures}")
        assert (restore_root / "a.txt").read_bytes() == b"alpha-v1"
        assert (restore_root / "empty").read_bytes() == b""
        assert (restore_root / "dir" / "nested.txt").read_bytes() == b"nested"
        assert (restore_root / "link").is_symlink()
        assert os.readlink(restore_root / "link") == "a.txt"

        # Incremental: change one file, second backup must upload only new content.
        (source / "a.txt").write_bytes(b"alpha-v2")
        second = make_executor().run()
        snapshot2 = index.latest_snapshot()
        assert snapshot2 is not None and snapshot2.snapshot_id != snapshot1.snapshot_id
        assert second.uploaded_objects >= 1
        restore_root2 = restore_root.with_name(restore_root.name + "-v2")
        report2 = RestoreExecutor(
            index=index, storage=storage, repository_key=key,
            target_root=restore_root2,
        ).restore(snapshot2.snapshot_id)
        if report2.failures:
            raise RuntimeError(f"second restore failures: {report2.failures}")
        assert (restore_root2 / "a.txt").read_bytes() == b"alpha-v2"

        # Retention/compaction + real remote integrity scan.
        from app.snapshot.catalog import CatalogCodec
        from app.snapshot.remote import RemoteSnapshotService
        service = RemoteSnapshotService(
            repo_id="delivery", storage=storage, ledger=ledger, index=index,
            layout=layout, work_dir=temp / "remote", retention=settings.retention,
            codec=CatalogCodec(key),
        )
        service.set_max_remote_snapshots(1)
        points = service.list_recovery_points()
        assert len(points) == 1
        integrity = service.scan_integrity(verify_catalogs=True)
        assert not integrity["corrupt"] and not integrity["invalid_catalogs"], integrity

        result = {
            "ok": True,
            "generation": outcome.generation,
            "first_snapshot": snapshot1.snapshot_id,
            "second_snapshot": snapshot2.snapshot_id,
            "first_files": outcome.files,
            "first_uploaded": outcome.uploaded_objects,
            "second_uploaded": second.uploaded_objects,
            "restore_files": report.restored_files,
            "retention_points": len(points),
            "integrity_checked": integrity["checked"],
            "zfs_version": environment.zfs_version,
            "dataset_guid": dataset_guid,
        }
        print(json.dumps(result, indent=2))
        return 0
    finally:
        with contextlib.suppress(Exception):
            if adapter is not None:
                for info in adapter.list_snapshots():
                    if info.name.startswith("s115delivery-"):
                        with contextlib.suppress(Exception):
                            adapter.cleanup_snapshot(info.name)
        shutil.rmtree(restore_root, ignore_errors=True)
        shutil.rmtree(restore_root.with_name(restore_root.name + "-v2"), ignore_errors=True)
        shutil.rmtree(source, ignore_errors=True)
        cleanup_folder(client, root.file_id)
        db.close()
        ledger_db.close()
        client.close()
        uploader.close()
        downloader.close()
        tokens.close()
        shutil.rmtree(temp, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())

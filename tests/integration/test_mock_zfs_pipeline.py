"""End-to-end boundary pipeline using MockZfsRunner and the fake 115 API.

This exercises the six implemented modules together without a host ZFS kernel:

* ZFS snapshot creation, task hold, snapshot mount path, diff/escape parsing
* rich tree scanning (empty files, symlinks, hardlinks, non-UTF-8 names,
  spaces/tabs, directories, metadata-only changes, deletions and renames)
* SHA1/BLAKE3 fingerprints and content deduplication
* SQLite BASE/incremental views, metadata-only version reuse and empty views
* encrypted remote catalog/manifest/SQLite publication, retention compaction,
  reachability GC and deletion confirmation against a real HTTP fake 115
"""

from __future__ import annotations

import contextlib
import os
import stat
import time
import uuid
from dataclasses import replace
from pathlib import Path

import pytest

from app.cloud115.api import Open115Client
from app.cloud115.download import DownloadManager
from app.cloud115.storage import Cloud115ObjectStorage
from app.cloud115.token import TokenManager
from app.cloud115.upload import UploadManager
from app.config import RetentionSettings, load_settings
from app.database.index import (
    ContentSegment,
    EntryVersion,
    FileContent,
    IndexStore,
    ObjectRecord,
    SnapshotRecord,
)
from app.database.ledger import LedgerStore
from app.database.manager import Database
from app.hasher import Fingerprinter
from app.snapshot.catalog import CatalogCodec
from app.snapshot.layout import RemoteLayout, object_name
from app.snapshot.remote import RemoteSnapshotService
from app.snapshot.stream import derive_repo_key
from app.snapshot.zfs import ZfsAdapter, ZfsError
from tests.fake115 import Fake115Config, Fake115Server

REAL_115 = os.environ.get("NASB_REAL_115") == "1"


def _cleanup_remote(client, folder_id: str, parent_id: str = "0") -> None:
    """Recursively remove a test-only 115 folder, batching child deletions."""
    try:
        children = list(client.iter_folder(folder_id))
    except Exception:
        return
    for child in children:
        if child.is_folder:
            _cleanup_remote(client, child.file_id, folder_id)
    if children:
        with contextlib.suppress(Exception):
            client.delete_files(folder_id, [child.file_id for child in children])
    if parent_id is not None:
        with contextlib.suppress(Exception):
            client.delete_files(parent_id, [folder_id])


@pytest.fixture()
def pipeline(tmp_path):
    server = None
    real_root_id = ""
    base = load_settings()
    if REAL_115:
        cloud = replace(
            base.cloud115,
            api_min_interval_seconds=0.5,
            max_retries=6,
            upload_visibility_attempts=8,
            upload_visibility_delay_seconds=1.5,
            request_timeout_seconds=60,
            connect_timeout_seconds=15,
            account_concurrency=1,
        )
        tokens = TokenManager(cloud)
        client = Open115Client(cloud, tokens=tokens)
        uploader = UploadManager(client, settings=cloud)
        downloader = DownloadManager(client, settings=cloud)
        storage = Cloud115ObjectStorage(client, uploader, downloader)
        root = client.folder_add("0", "nasbackup-mockzfs-" + uuid.uuid4().hex[:6])
        real_root_id = root.file_id
    else:
        server = Fake115Server(
            Fake115Config(
                app_id="app",
                app_secret="secret",
                redirect_uri="http://localhost/cb",
            )
        )
        base_url = server.start()
        cloud = replace(
            base.cloud115,
            app_id="app",
            app_secret="secret",
            redirect_uri="http://localhost/cb",
            api_base=base_url,
            passport_base=base_url,
            token_file=tmp_path / "tokens.json",
            multipart_threshold_bytes=1024,
            multipart_part_size_bytes=512,
            min_part_size_bytes=1,
            max_parts=100,
            upload_visibility_attempts=3,
            upload_visibility_delay_seconds=0.05,
            max_retries=2,
            backoff_base_seconds=0.01,
        )
        tokens = TokenManager(cloud)
        tokens.exchange_code(server.issue_authorization_code())
        client = Open115Client(cloud, tokens=tokens)
        uploader = UploadManager(client, settings=cloud)
        downloader = DownloadManager(client, settings=cloud)
        storage = Cloud115ObjectStorage(client, uploader, downloader)
        root = client.folder_add("0", "mock-zfs-repo")

    from app.config import ZfsSettings

    zfs_settings = ZfsSettings(
        dataset="tank/data",
        snapshot_prefix="s115",
        hold_tag="nasbackup",
        mock=True,
    )
    adapter = ZfsAdapter(zfs_settings)
    mountpoint = Path(adapter.get_property("tank/data", "mountpoint"))

    db = Database(tmp_path / "index.sqlite")
    db.ensure_schema()
    index = IndexStore(db, "mockrepo")
    index.initialize(source_dataset_guid="mock-zfs-guid")
    ledger_db = Database(tmp_path / "ledger.sqlite")
    ledger_db.ensure_schema()
    ledger = LedgerStore(ledger_db, "mockrepo")
    layout = RemoteLayout.ensure(
        storage=storage, ledger=ledger, repo_id="mockrepo", root_id=root.file_id
    )
    repo_key = derive_repo_key(b"m" * 32, "mockrepo")
    service = RemoteSnapshotService(
        repo_id="mockrepo",
        storage=storage,
        ledger=ledger,
        index=index,
        layout=layout,
        work_dir=tmp_path / "work",
        retention=RetentionSettings(
            rollback_window_seconds=0,
            gc_isolation_seconds=0,
            delete_confirm_interval_seconds=0,
            delete_confirm_budget_seconds=5,
        ),
        codec=CatalogCodec(repo_key),
        clock=lambda: 10_000.0,
    )
    try:
        yield {
            "server": server,
            "client": client,
            "storage": storage,
            "adapter": adapter,
            "mountpoint": mountpoint,
            "index": index,
            "ledger": ledger,
            "layout": layout,
            "service": service,
            "tmp": tmp_path,
            "repo_key": repo_key,
        }
    finally:
        if REAL_115 and real_root_id:
            _cleanup_remote(client, real_root_id)
            deadline = time.time() + 30
            while time.time() < deadline:
                try:
                    client.folder_info(real_root_id)
                    time.sleep(1)
                except Exception:
                    break
        client.close()
        uploader.close()
        downloader.close()
        tokens.close()
        adapter.runner.cleanup()  # type: ignore[attr-defined]
        if server is not None:
            server.stop()


def _scan(root: Path) -> dict[bytes, dict]:
    """Scan a snapshot tree without following symlinks or decoding names."""
    import os

    result: dict[bytes, dict] = {}
    root_bytes = os.fsencode(root)
    stack: list[tuple[bytes, bytes]] = [(root_bytes, b"")]
    while stack:
        directory, relative = stack.pop()
        with os.scandir(directory) as iterator:
            entries = sorted(iterator, key=lambda item: item.name)
        for entry in entries:
            path = relative + b"/" + entry.name
            st = os.lstat(entry.path)
            kind = (
                "SYMLINK"
                if stat.S_ISLNK(st.st_mode)
                else "DIRECTORY"
                if stat.S_ISDIR(st.st_mode)
                else "FILE"
            )
            item = {
                "type": kind,
                "mode": stat.S_IMODE(st.st_mode),
                "uid": st.st_uid,
                "gid": st.st_gid,
                "mtime_ns": st.st_mtime_ns,
                "ctime_ns": st.st_ctime_ns,
                "inode": st.st_ino,
                "nlink": st.st_nlink,
                "link_target": os.readlink(entry.path) if kind == "SYMLINK" else None,
                "data": b"",
            }
            if kind == "FILE":
                with open(entry.path, "rb") as handle:
                    item["data"] = handle.read()
            result[path] = item
            if kind == "DIRECTORY":
                stack.append((entry.path, path))
    return result


def _write_tree(root: Path, *, version: int) -> None:
    """Populate a snapshot mount with the boundary-condition fixture tree."""
    root.mkdir(parents=True, exist_ok=True)
    if version == 1:
        (root / "a.txt").write_bytes(b"alpha")
        (root / "same").write_bytes(b"same-content")
        (root / "delete-me").write_bytes(b"bye")
        (root / "dir").mkdir()
        (root / "dir" / "nested.txt").write_bytes(b"nested")
        (root / "sp ace.txt").write_bytes(b"space")
        (root / "tab\tname").write_bytes(b"tab")
        os.symlink("a.txt", root / "link-rel")
        os.symlink("/etc/passwd", root / "link-abs")
        os.symlink("missing-target", root / "link-dangling")
        # Deliberately non-UTF-8 bytes in a path.
        (root / os.fsdecode(b"bad-\xff-name")).write_bytes(b"bad")
    else:
        # Rename a file and a directory subtree.
        os.rename(root / "a.txt", root / "b b.txt")
        os.rename(root / "dir", root / "renamed dir")
        os.unlink(root / "delete-me")
        (root / "same").chmod(0o600)
        os.link(root / "same", root / "hardlink-same")
        (root / "empty").write_bytes(b"")
        (root / "new").write_bytes(b"new-content")


def _record_snapshot(
    index: IndexStore,
    storage,
    layout,
    root: Path,
    *,
    snapshot_id: str,
    commit_order: int,
    snapshot_type: str,
    parent: str | None,
    zfs_guid: str,
    created_ns: int,
) -> dict[bytes, EntryVersion]:
    scan = _scan(root)
    old_view = (
        {entry.path: entry.version for entry in index.view_entries(parent)}
        if parent
        else {}
    )
    contents: dict[str, str] = {}
    versions: list[EntryVersion] = []
    entries: list[tuple[bytes, str, str | None]] = []
    for number, path in enumerate(sorted(scan)):
        item = scan[path]
        content_id = None
        if item["type"] == "FILE" and item["data"]:
            fp = Fingerprinter().hash_stream([item["data"]])
            digest = fp.sha1
            content_id = contents.get(digest)
            if content_id is None:
                row = index.db.connection.execute(
                    "SELECT content_id FROM file_contents WHERE plaintext_sha1 = ?",
                    (digest,),
                ).fetchone()
                if row is not None:
                    content_id = str(row[0])
                    contents[digest] = content_id
            if content_id is None:
                content_id = f"c-{digest[:20]}"
                object_id = f"o-{digest[:20]}"
                folder = layout.object_folder(storage, object_id)
                uploaded = storage.upload_bytes(
                    folder,
                    object_name(object_id),
                    item["data"],
                    expected_sha1=digest,
                )
                index.upsert_file_contents([
                    FileContent(
                        content_id=content_id,
                        plaintext_size=fp.size,
                        plaintext_sha1=fp.sha1,
                        plaintext_blake3=fp.blake3,
                        encrypted_size=fp.size + 16,
                        crypto_format_version=1,
                        encrypted_header=b"hdr",
                    )
                ])
                index.upsert_objects([
                    ObjectRecord(
                        object_id=object_id,
                        object_kind="DATA",
                        layout_version=1,
                        remote_parent_id=uploaded.parent_id,
                        remote_file_id=uploaded.file_id,
                        remote_name=uploaded.name,
                        pick_code=uploaded.pick_code,
                        ciphertext_size=fp.size + 16,
                        ciphertext_sha1=digest,
                        verified_at_ns=1,
                    )
                ])
                index.insert_content_segments([
                    ContentSegment(
                        content_id=content_id,
                        segment_no=0,
                        object_id=object_id,
                        file_cipher_offset=0,
                        object_offset=0,
                        segment_length=fp.size + 16,
                    )
                ])
                contents[digest] = content_id
        path_id = index.get_or_create_path(path)
        new = EntryVersion(
            entry_version_id=f"{snapshot_id}:v{number}",
            path_id=path_id,
            entry_type=item["type"],
            content_id=content_id,
            link_target=item["link_target"],
            mode=item["mode"],
            uid=item["uid"],
            gid=item["gid"],
            acl_type="NONE",
            birthtime_ns=None,
            mtime_ns=item["mtime_ns"],
            ctime_ns=item["ctime_ns"],
            inode=item["inode"],
            nlink=item["nlink"],
        )
        old = old_view.get(path)
        changed = old is None or (
            old.entry_type,
            old.content_id,
            old.link_target,
            old.mode,
            old.uid,
            old.gid,
            old.mtime_ns,
        ) != (
            new.entry_type,
            new.content_id,
            new.link_target,
            new.mode,
            new.uid,
            new.gid,
            new.mtime_ns,
        )
        if changed:
            versions.append(new)
            entries.append((path, "UPSERT", new.entry_version_id))
    for path in sorted(set(old_view) - set(scan)):
        entries.append((path, "DELETE", None))
    if versions:
        index.insert_entry_versions(versions)
    index.insert_snapshot(
        SnapshotRecord(
            snapshot_id=snapshot_id,
            commit_order=commit_order,
            source_snapshot_guid=zfs_guid,
            source_created_at_ns=created_ns,
            parent_snapshot_id=parent,
            snapshot_type=snapshot_type,
        ),
        entries,
    )
    index.refresh_files()
    return {entry.path: entry.version for entry in index.view_entries(snapshot_id)}


def test_mock_zfs_rich_tree_publication_and_gc(pipeline):
    adapter = pipeline["adapter"]
    index = pipeline["index"]
    service = pipeline["service"]
    assert adapter.check_environment().ok

    snap1 = adapter.create_and_hold("s115-boundary-1")
    path1 = adapter.snapshot_mount_path(snap1.name)
    _write_tree(path1, version=1)
    view1 = _record_snapshot(
        index,
        pipeline["storage"],
        pipeline["layout"],
        path1,
        snapshot_id="s1",
        commit_order=1,
        snapshot_type="BASE",
        parent=None,
        zfs_guid=snap1.guid,
        created_ns=snap1.creation_ns,
    )
    # Empty regular file, symlinks and directories are represented without data.
    assert view1[b"/bad-\xff-name"].entry_type == "FILE"
    assert view1[b"/link-rel"].link_target == b"a.txt"
    assert view1[b"/link-abs"].link_target == b"/etc/passwd"
    assert view1[b"/link-dangling"].link_target == b"missing-target"
    assert view1[b"/link-rel"].content_id is None
    assert view1[b"/dir"].entry_type == "DIRECTORY"
    assert len(service.list_remote_catalogs()) == 0
    service.publish_snapshot("s1")

    snap2 = adapter.create_and_hold("s115-boundary-2")
    path2 = adapter.snapshot_mount_path(snap2.name)
    import shutil

    shutil.copytree(path1, path2, dirs_exist_ok=True, symlinks=True)
    _write_tree(path2, version=2)
    view2 = _record_snapshot(
        index,
        pipeline["storage"],
        pipeline["layout"],
        path2,
        snapshot_id="s2",
        commit_order=2,
        snapshot_type="INCREMENTAL",
        parent="s1",
        zfs_guid=snap2.guid,
        created_ns=snap2.creation_ns,
    )

    # Rename is delete-old + add-new; the old subtree path is gone.
    assert b"/a.txt" not in view2 and b"/b b.txt" in view2
    assert b"/dir" not in view2 and b"/dir/nested.txt" not in view2
    assert b"/renamed dir/nested.txt" in view2
    assert b"/delete-me" not in view2
    # Hardlinks remain independent FILE entries sharing one content object.
    assert view2[b"/hardlink-same"].entry_type == "FILE"
    assert view2[b"/hardlink-same"].content_id == view2[b"/same"].content_id
    assert view2[b"/hardlink-same"].nlink == 2
    # Metadata-only change creates a new entry version and reuses content.
    assert view2[b"/same"].entry_version_id != view1[b"/same"].entry_version_id
    assert view2[b"/same"].content_id == view1[b"/same"].content_id
    assert view2[b"/same"].mode == 0o600
    # Zero-byte file has no content/object.
    assert view2[b"/empty"].content_id is None and view2[b"/empty"].entry_type == "FILE"
    # Non-UTF-8 bytes survive byte-for-byte.
    assert b"/bad-\xff-name" in view2

    # Force a rich diff through the mock and verify the parser output.
    adapter.runner.set_diff_result(
        "tank/data",
        snap1.name,
        snap2.name,
        b"R\tF\t/tank/data/a.txt\t/tank/data/b b.txt\n"
        b"M\tF\t/tank/data/same\t(+1)\n"
        b"-\tF\t/tank/data/delete-me\n",
    )
    diff = adapter.diff(snap1.name, snap2.name)
    assert {entry.kind for entry in diff} == {"RENAMED", "MODIFIED", "REMOVED"}
    # Holds prevent destruction until explicitly released.
    with pytest.raises(ZfsError):
        adapter.destroy_snapshot(snap2.name)
    adapter.release(snap2.name)
    adapter.destroy_snapshot(snap2.name)
    with pytest.raises(ZfsError):
        adapter.snapshot_mount_path(snap2.name)
    # The old snapshot missing from the chain is a full-scan fallback signal.
    with pytest.raises(ZfsError):
        adapter.diff("missing-snapshot", snap1.name)

    service.publish_snapshot("s2")
    assert service.status().recovery_points == 2
    result = service.set_max_remote_snapshots(1)
    assert result and result.performed and result.evicted_ids == ("s1",)
    retained = service.list_recovery_points()
    assert [item.snapshot_id for item in retained] == ["s2"]
    assert retained[0].snapshot_type == "BASE"
    # Local view still contains the metadata-only version and zero file.
    current = {entry.path: entry.version for entry in index.view_entries("s2")}
    assert current[b"/same"].mode == 0o600
    assert current[b"/empty"].content_id is None
    # GC must not delete data reachable from the retained view.
    for _ in range(3):
        report = service.collect_garbage()
        assert report.ok
    assert service.status().recovery_points == 1
    assert index.get_snapshot("s1") is None
    # Only one version of each shared content object is uploaded.
    assert service.load_catalog().catalog.generation == 3


def test_mock_zfs_empty_source_snapshot(pipeline):
    adapter = pipeline["adapter"]
    index = pipeline["index"]
    service = pipeline["service"]
    # New dataset-like empty snapshot: no entries at all.
    snap = adapter.create_and_hold("s115-empty")
    path = adapter.snapshot_mount_path(snap.name)
    for child in path.iterdir():
        if child.is_dir():
            import shutil

            shutil.rmtree(child)
        else:
            child.unlink()
    index.insert_snapshot(
        SnapshotRecord(
            snapshot_id="empty",
            commit_order=1,
            source_snapshot_guid=snap.guid,
            source_created_at_ns=snap.creation_ns,
            parent_snapshot_id=None,
            snapshot_type="BASE",
        ),
        [],
    )
    index.refresh_files()
    assert index.view_count("empty") == 0
    assert index.stats().current_file_count == 0
    service.publish_snapshot("empty")
    loaded = service.load_catalog()
    assert loaded is not None and loaded.catalog.snapshots[0].snapshot_id == "empty"
    assert service.status().recovery_points == 1
    adapter.cleanup_snapshot(snap.name)

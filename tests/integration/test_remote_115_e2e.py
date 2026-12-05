from __future__ import annotations

import hashlib
from dataclasses import replace

import blake3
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
from app.snapshot.catalog import CatalogCodec
from app.snapshot.layout import RemoteLayout, object_name
from app.snapshot.remote import RemoteSnapshotService
from tests.fake115 import Fake115Config, Fake115Server


@pytest.fixture()
def stack(tmp_path):
    server = Fake115Server(
        Fake115Config(app_id="app", app_secret="secret", redirect_uri="http://localhost/cb")
    )
    base_url = server.start()
    base = load_settings()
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
    root = client.folder_add("0", "repo-root")

    db = Database(tmp_path / "index.sqlite")
    db.ensure_schema()
    index = IndexStore(db, "repo1")
    index.initialize(source_dataset_guid="dataset-guid")
    ledger_db = Database(tmp_path / "ledger.sqlite")
    ledger_db.ensure_schema()
    ledger = LedgerStore(ledger_db, "repo1")
    layout = RemoteLayout.ensure(
        storage=storage, ledger=ledger, repo_id="repo1", root_id=root.file_id
    )
    service = RemoteSnapshotService(
        repo_id="repo1",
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
        codec=CatalogCodec(b"k" * 32),
        clock=lambda: 10_000.0,
    )
    try:
        yield {
            "server": server,
            "client": client,
            "storage": storage,
            "index": index,
            "ledger": ledger,
            "layout": layout,
            "service": service,
            "tmp": tmp_path,
        }
    finally:
        client.close()
        uploader.close()
        downloader.close()
        tokens.close()
        server.stop()


def _add_content(index, storage, layout, content_id, object_id, data):
    digest = hashlib.sha1(data, usedforsecurity=False).hexdigest().upper()
    folder = layout.object_folder(storage, object_id)
    uploaded = storage.upload_bytes(
        folder, object_name(object_id), data, expected_sha1=digest
    )
    index.upsert_file_contents([
        FileContent(
            content_id=content_id,
            plaintext_size=len(data),
            plaintext_sha1=digest,
            plaintext_blake3=blake3.blake3(data).hexdigest(),
            encrypted_size=len(data),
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
            ciphertext_size=len(data),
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
            segment_length=len(data),
        )
    ])


def test_publish_compact_gc_against_115_api(stack):
    storage = stack["storage"]
    index = stack["index"]
    layout = stack["layout"]
    service = stack["service"]

    for number in range(1, 5):
        data = f"content-{number}".encode()
        _add_content(
            index, storage, layout, f"c{number}", f"o{number}", data
        )
        pid = index.get_or_create_path(f"/file{number}.txt".encode())
        version = EntryVersion(
            entry_version_id=f"v{number}",
            path_id=pid,
            entry_type="FILE",
            content_id=f"c{number}",
            mode=0o644,
            uid=1000,
            gid=1000,
            mtime_ns=number,
            ctime_ns=number,
            inode=number,
            nlink=1,
        )
        index.insert_entry_versions([version])
        index.insert_snapshot(
            SnapshotRecord(
                snapshot_id=f"s{number}",
                commit_order=number,
                source_snapshot_guid=f"zg{number}",
                source_created_at_ns=number * 1000,
                parent_snapshot_id=f"s{number - 1}" if number > 1 else None,
                snapshot_type="BASE" if number == 1 else "INCREMENTAL",
            ),
            [(f"/file{number}.txt".encode(), "UPSERT", f"v{number}")],
        )
        service.publish_snapshot(f"s{number}")

    assert service.status().recovery_points == 4
    result = service.compact(max_snapshots=3)
    assert result.performed and result.evicted_ids == ("s1",)
    assert [s.snapshot_id for s in service.list_recovery_points()] == ["s2", "s3", "s4"]
    assert index.get_snapshot("s1") is None

    first = service.collect_garbage()
    second = service.collect_garbage()
    assert first.ok and second.ok
    assert second.deleted > 0

    catalogs = {
        entry.name
        for entry in storage.list_folder(layout.catalogs_id)
    }
    assert "5.bin" in catalogs
    assert "4.bin" not in catalogs
    # s2 becomes the new full BASE, so it inherits s1's file1 content.  o1 is
    # therefore still referenced and must be retained by GC.
    object_names = set()
    for entry in storage.list_folder(layout.objects_id):
        if entry.is_folder:
            for child in storage.list_folder(entry.file_id):
                object_names.add(child.name)
    assert "o1.bin" in object_names
    assert "o2.bin" in object_names
    status = service.status()
    assert status.generation == 5 and status.recovery_points == 3
    # Catalog download + decode works after GC.
    assert service.load_catalog().catalog.generation == 5
    # Remote operations actually used the documented delete API.
    assert server_delete_requests(stack["server"]) >= 1


def server_delete_requests(server) -> int:
    return sum(
        1
        for request in server.requests()
        if request.get("path", "").endswith("/open/ufile/delete")
    )

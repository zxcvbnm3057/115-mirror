from __future__ import annotations

import multiprocessing
import os
import signal
import time
import uuid
from dataclasses import replace
from pathlib import Path

import pytest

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
from app.snapshot.layout import RemoteLayout
from app.snapshot.stream import derive_repo_key
from app.snapshot.zfs import ZfsAdapter
from tests.fake115 import Fake115Config, Fake115Server


def _child_backup(base_url: str, token_file: str, db_path: str, ledger_path: str,
                  work_dir: str, ready) -> None:
    from app.backup.engine import BackupExecutor
    from app.cloud115.api import Open115Client
    from app.cloud115.download import DownloadManager
    from app.cloud115.storage import Cloud115ObjectStorage
    from app.cloud115.token import TokenManager
    from app.cloud115.upload import UploadManager
    from app.config import ZfsSettings, load_settings
    from app.database.index import IndexStore
    from app.database.ledger import LedgerStore
    from app.database.manager import Database
    from app.snapshot.layout import RemoteLayout
    from app.snapshot.stream import derive_repo_key
    from app.snapshot.zfs import ZfsAdapter

    base = load_settings()
    cloud = replace(
        base.cloud115, app_id="app", app_secret="secret",
        redirect_uri="http://localhost/cb", api_base=base_url,
        passport_base=base_url, token_file=Path(token_file),
    )
    tokens = TokenManager(cloud)
    client = Open115Client(cloud, tokens=tokens)
    uploader = UploadManager(client, settings=cloud)
    downloader = DownloadManager(client, settings=cloud)
    storage = Cloud115ObjectStorage(client, uploader, downloader)
    db = Database(db_path, create=False)
    index = IndexStore(db, "kill9")
    ledger_db = Database(ledger_path, create=False)
    ledger = LedgerStore(ledger_db, "kill9")
    layout = RemoteLayout.load(ledger)
    assert layout is not None
    zfs = ZfsAdapter(ZfsSettings(dataset="tank/data", mock=True))
    zfs.runner.set_live_tree("tank/data", {b"a.txt": b"alpha", b"b.txt": b"beta"})  # type: ignore[attr-defined]

    def hook(point: str) -> None:
        if point == "after_catalog_published":
            ready.set()
            time.sleep(60)

    BackupExecutor(
        repo_id="kill9", dataset="tank/data", source_subdir="",
        database=db, index=index, ledger=ledger, layout=layout,
        storage=storage, zfs=zfs, settings=replace(
            base,
            zfs=zfs.settings,
            retention=RetentionSettings(
                rollback_window_seconds=0, gc_isolation_seconds=0,
                delete_confirm_interval_seconds=0,
                delete_confirm_budget_seconds=5,
            ),
        ),
        repo_key=derive_repo_key(b"k" * 32, "kill9"),
        work_dir=work_dir, fault_hook=hook,
    ).run()
    client.close()
    uploader.close()
    downloader.close()
    tokens.close()
    ledger_db.close()


@pytest.fixture()
def kill9_env(tmp_path):
    server = Fake115Server(
        Fake115Config(app_id="app", app_secret="secret", redirect_uri="http://localhost/cb")
    )
    base_url = server.start()
    base = load_settings()
    cloud = replace(
        base.cloud115, app_id="app", app_secret="secret",
        redirect_uri="http://localhost/cb", api_base=base_url,
        passport_base=base_url, token_file=tmp_path / "tokens.json",
        multipart_threshold_bytes=1024, multipart_part_size_bytes=512,
        min_part_size_bytes=1, max_parts=100,
        upload_visibility_attempts=3, upload_visibility_delay_seconds=0.05,
        max_retries=2, backoff_base_seconds=0.01,
    )
    tokens = TokenManager(cloud)
    tokens.exchange_code(server.issue_authorization_code())
    client = Open115Client(cloud, tokens=tokens)
    uploader = UploadManager(client, settings=cloud)
    downloader = DownloadManager(client, settings=cloud)
    storage = Cloud115ObjectStorage(client, uploader, downloader)
    root = client.folder_add("0", "kill9-" + uuid.uuid4().hex[:6])
    db_path = tmp_path / "index.sqlite"
    db = Database(db_path)
    db.ensure_schema()
    index = IndexStore(db, "kill9")
    index.initialize(source_dataset_guid="g")
    ledger_path = tmp_path / "index.ledger.sqlite"
    ledger_db = Database(ledger_path)
    ledger_db.ensure_schema()
    ledger = LedgerStore(ledger_db, "kill9")
    layout = RemoteLayout.ensure(storage=storage, ledger=ledger, repo_id="kill9", root_id=root.file_id)
    try:
        yield {
            "server": server, "base_url": base_url, "token_file": tmp_path / "tokens.json",
            "client": client, "storage": storage, "db": db, "db_path": db_path,
            "index": index, "ledger": ledger, "ledger_path": ledger_path,
            "layout": layout, "tmp": tmp_path,
        }
    finally:
        client.close()
        uploader.close()
        downloader.close()
        tokens.close()
        ledger_db.close()
        server.stop()


def test_kill9_after_catalog_publish_recovers(kill9_env):
    ctx = multiprocessing.get_context("fork")
    ready = ctx.Event()
    process = ctx.Process(
        target=_child_backup,
        args=(
            kill9_env["base_url"], str(kill9_env["token_file"]),
            str(kill9_env["db_path"]), str(kill9_env["ledger_path"]),
            str(kill9_env["tmp"] / "work"), ready,
        ),
    )
    process.start()
    assert ready.wait(30), "child did not reach catalog publish"
    os.kill(process.pid, signal.SIGKILL)
    process.join(10)
    assert process.exitcode == -signal.SIGKILL
    # The next backup must reconcile the published generation, abandon the
    # killed task, and continue with a new generation.
    zfs = ZfsAdapter(ZfsSettings(dataset="tank/data", mock=True))
    zfs.runner.set_live_tree("tank/data", {b"a.txt": b"alpha", b"b.txt": b"beta"})  # type: ignore[attr-defined]
    outcome = BackupExecutor(
        repo_id="kill9", dataset="tank/data", source_subdir="",
        database=kill9_env["db"], index=kill9_env["index"],
        ledger=kill9_env["ledger"], layout=kill9_env["layout"],
        storage=kill9_env["storage"], zfs=zfs, settings=replace(
            load_settings(), zfs=zfs.settings,
            retention=RetentionSettings(
                rollback_window_seconds=0, gc_isolation_seconds=0,
                delete_confirm_interval_seconds=0,
                delete_confirm_budget_seconds=5,
            ),
        ),
        repo_key=derive_repo_key(b"k" * 32, "kill9"),
        work_dir=kill9_env["tmp"] / "work2",
    ).run()
    assert outcome.generation >= 2
    latest = kill9_env["index"].latest_snapshot()
    paths = {entry.path for entry in kill9_env["index"].view_entries(latest.snapshot_id)}
    assert {b"/a.txt", b"/b.txt"} <= paths

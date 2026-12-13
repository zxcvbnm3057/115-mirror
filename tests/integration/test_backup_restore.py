from __future__ import annotations

import io
import json
import os
import time
import uuid
from dataclasses import replace
from pathlib import Path

import pytest

from app.backup.blocks import BLOCK_HEADER_SIZE
from app.backup.engine import BackupExecutor
from app.cloud115.api import Open115Client
from app.cloud115.download import DownloadManager
from app.cloud115.storage import Cloud115ObjectStorage
from app.cloud115.token import TokenManager
from app.cloud115.upload import UploadManager
from app.config import RetentionSettings, ZfsSettings, load_settings
from app.crypto.file import HEADER_FIXED_SIZE, WRAPPED_DEK_SIZE, ciphertext_size
from app.database.index import IndexStore
from app.database.ledger import LedgerStore, TaskRecord
from app.database.manager import Database
from app.database.schema import TaskStatus
from app.restore.engine import RestoreContentReader, RestoreExecutor
from app.snapshot.catalog import CatalogCodec
from app.snapshot.layout import RemoteLayout
from app.snapshot.zfs import ZfsAdapter, snapshot_name
from tests.fake115 import Fake115Config, Fake115Server

REAL_115 = os.environ.get("NASB_REAL_115") == "1"


def _cleanup_remote(client, folder_id: str, parent_id: str = "0") -> None:
    try:
        children = list(client.iter_folder(folder_id))
    except Exception:
        return
    for child in children:
        if child.is_folder:
            _cleanup_remote(client, child.file_id, folder_id)
    import contextlib

    for child in children:
        with contextlib.suppress(Exception):
            client.delete_files(folder_id, [child.file_id])
    with contextlib.suppress(Exception):
        client.delete_files(parent_id, [folder_id])


@pytest.fixture()
def env(tmp_path):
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
        )
        tokens = TokenManager(cloud)
        client = Open115Client(cloud, tokens=tokens)
        uploader = UploadManager(client, settings=cloud)
        downloader = DownloadManager(client, settings=cloud)
        storage = Cloud115ObjectStorage(client, uploader, downloader)
        root = client.folder_add("0", "nasbackup-engine-" + uuid.uuid4().hex[:6])
        real_root_id = root.file_id
    else:
        server = Fake115Server(
            Fake115Config(app_id="app", app_secret="secret", redirect_uri="http://localhost/cb")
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
        root = client.folder_add("0", "backup-engine")
    zfs_settings = ZfsSettings(
        dataset="tank/data", snapshot_prefix="s115", hold_tag="nasbackup", mock=True
    )
    adapter = ZfsAdapter(zfs_settings)
    db = Database(tmp_path / "index.sqlite")
    db.ensure_schema()
    index = IndexStore(db, "backuprepo")
    index.initialize(source_dataset_guid="guid")
    ledger_db = Database(tmp_path / "ledger.sqlite")
    ledger_db.ensure_schema()
    ledger = LedgerStore(ledger_db, "backuprepo")
    layout = RemoteLayout.ensure(
        storage=storage, ledger=ledger, repo_id="backuprepo", root_id=root.file_id
    )
    repo_key = b"m" * 32
    settings = base
    settings = replace(
        settings,
        cloud115=cloud,
        zfs=zfs_settings,
        retention=RetentionSettings(
            rollback_window_seconds=0,
            gc_isolation_seconds=0,
            delete_confirm_interval_seconds=0,
            delete_confirm_budget_seconds=5,
        ),
    )
    try:
        yield {
            "server": server,
            "client": client,
            "storage": storage,
            "adapter": adapter,
            "db": db,
            "index": index,
            "ledger": ledger,
            "layout": layout,
            "settings": settings,
            "repo_key": repo_key,
            "tmp": tmp_path,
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


def run_backup(env):
    executor = BackupExecutor(
        repo_id="backuprepo",
        dataset="tank/data",
        source_subdir="",
        database=env["db"],
        index=env["index"],
        ledger=env["ledger"],
        layout=env["layout"],
        storage=env["storage"],
        zfs=env["adapter"],
        settings=env["settings"],
        repo_key=env["repo_key"],
        work_dir=env["tmp"] / "work",
    )
    return executor.run()


def test_backup_reports_independent_stage_progress(env):
    adapter = env["adapter"]
    adapter.runner.set_live_tree(
        "tank/data",
        {
            b"stage-a.bin": b"A" * 2048,
            b"stage-b.bin": b"B" * 4096,
        },
    )
    updates = []

    def progress(phase, done, total, message, *, metrics=None):
        if metrics and "stages" in metrics:
            updates.append(metrics)

    executor = BackupExecutor(
        repo_id="backuprepo",
        dataset="tank/data",
        source_subdir="",
        database=env["db"],
        index=env["index"],
        ledger=env["ledger"],
        layout=env["layout"],
        storage=env["storage"],
        zfs=adapter,
        settings=env["settings"],
        repo_key=env["repo_key"],
        work_dir=env["tmp"] / "work",
        progress=progress,
    )
    executor.run()
    assert updates
    last = updates[-1]
    stages = last["stages"]
    assert set(stages) == {"SCAN_HASH", "PACK", "UPLOAD"}
    assert last["scan_complete"] is True
    assert last["expected_upload_bytes"] > 0
    assert stages["SCAN_HASH"]["done"] > 0
    assert "2 项" in stages["SCAN_HASH"]["message"]
    assert stages["PACK"]["done"] > 0
    assert stages["UPLOAD"]["done"] == stages["UPLOAD"]["total"] > 0
    assert stages["UPLOAD"]["state"] == "done"


def _live_tree(env):
    return {
        b"a.txt": b"alpha",
        b"empty": b"",
        b"sp ace.txt": b"space",
        b"bad-\xff": b"binary-name",
    }


def test_cli_remote_recovery_needs_only_115_folder_and_dataset_key(env, monkeypatch, capsys):
    from app import cli

    env["adapter"].runner.set_live_tree("tank/data", {b"proof.txt": b"one"})
    first = run_backup(env)
    env["adapter"].runner.set_live_tree("tank/data", {b"proof.txt": b"two"})
    second = run_backup(env)
    assert second.generation == first.generation + 1

    fresh = env["tmp"] / "fresh-host"
    settings = env["settings"]
    fresh_paths = replace(settings.paths, **{
        name: fresh / name for name in ("data_dir", "database_dir", "log_dir", "temp_dir", "state_dir", "secret_dir")
    })
    monkeypatch.setattr(cli, "load_settings", lambda _: replace(settings, paths=fresh_paths))
    destination = fresh / "restored"
    command = [
        "restore", "run", "--remote-root-id", env["layout"].root_id,
        "--key-stdin", "--target", str(destination),
    ]
    monkeypatch.setattr("sys.stdin", io.StringIO("42" * 32 + "\n"))
    assert cli.main(command) == 2
    assert not destination.exists()
    capsys.readouterr()

    monkeypatch.setattr("sys.stdin", io.StringIO(env["repo_key"].hex() + "\n"))
    assert cli.main(command) == 0
    assert (destination / "proof.txt").read_bytes() == b"two"
    assert "rollback" in capsys.readouterr().err
    for name in ("repositories.json", "dataset-keys.json", "local-key"):
        assert not (fresh_paths.state_dir / name).exists()
    assert not list(fresh_paths.temp_dir.iterdir())

    # A second fresh host operation can rebuild its GC candidate set from the
    # remote chain. A preview must not retire even a known superseded catalog.
    gc = ["remote", "gc", "--remote-root-id", env["layout"].root_id, "--key-stdin"]
    def catalog_names():
        return {
            item.name
            for item in env["storage"].list_folder(env["layout"].catalogs_id)
        }
    original = catalog_names()
    monkeypatch.setattr("sys.stdin", io.StringIO(env["repo_key"].hex() + "\n"))
    assert cli.main(gc) == 0
    preview = json.loads(capsys.readouterr().out)
    assert preview["dry_run"] and preview["examined"] > 0 and preview["deleted"] == 0
    assert catalog_names() == original
    monkeypatch.setattr("sys.stdin", io.StringIO(env["repo_key"].hex() + "\n"))
    assert cli.main([*gc, "--confirm-remote-gc"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert not report["dry_run"] and report["generation"] == second.generation
    assert report["waiting"] > 0  # deletion must be confirmed separately
    assert catalog_names() != original
    monkeypatch.setattr("sys.stdin", io.StringIO(env["repo_key"].hex() + "\n"))
    assert cli.main([*gc, "--confirm-remote-gc"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["deleted"] > 0
    assert not (fresh_paths.state_dir / "repositories.json").exists()


def test_backup_then_restore_and_incremental(env):
    adapter = env["adapter"]
    runner = adapter.runner
    runner.set_live_tree("tank/data", _live_tree(env))
    first = run_backup(env)
    assert first.generation == 1
    assert first.files == 4
    assert first.uploaded_objects == 3  # empty has no object
    snapshots = env["index"].list_snapshots()
    assert len(snapshots) == 1 and snapshots[0].snapshot_type == "BASE"
    current = {entry.path: entry.version for entry in env["index"].view_entries(snapshots[0].snapshot_id)}
    assert current[b"/empty"].content_id is None
    assert current[b"/a.txt"].content_id is not None
    content = env["index"].get_content(current[b"/a.txt"].content_id)
    assert content and content.encrypted_header
    assert content.encrypted_size > content.plaintext_size
    task = env["ledger"].get_task(first.task_id)
    assert task is not None and task.status == "COMPLETED"

    target = env["tmp"] / "restore1"
    report = RestoreExecutor(
        index=env["index"],
        storage=env["storage"],
        repository_key=env["repo_key"],
        target_root=target,
    ).restore(snapshots[0].snapshot_id)
    assert report.failures == ()
    assert (target / "a.txt").read_bytes() == b"alpha"
    assert (target / "empty").read_bytes() == b""
    assert (target / "sp ace.txt").read_bytes() == b"space"
    assert os.fsdecode(b"bad-\xff") in os.listdir(target)
    reader = RestoreContentReader(
        lambda idx: RestoreExecutor(
            index=idx,
            storage=env["storage"],
            repository_key=env["repo_key"],
            target_root=env["tmp"] / "reader-temp",
        )
    )
    streamed = b"".join(
        reader.iter_plaintext(env["index"], snapshots[0].snapshot_id, b"/a.txt")
    )
    assert streamed == b"alpha"

    # Content unchanged: no new object, all contents reused.
    second = run_backup(env)
    assert second.generation == 2
    assert second.uploaded_objects == 0
    # Incremental zfs diff has no candidates for an unchanged snapshot.
    assert second.files == 0
    second_latest = env["index"].latest_snapshot()
    second_view = {
        entry.path: entry.version
        for entry in env["index"].view_entries(second_latest.snapshot_id)
    }
    assert second_view[b"/a.txt"].content_id == current[b"/a.txt"].content_id

    # Change one file, delete one, add one.
    tree = _live_tree(env)
    tree[b"a.txt"] = b"alpha-changed"
    del tree[b"sp ace.txt"]
    tree[b"new.txt"] = b"new"
    runner.set_live_tree("tank/data", tree)
    third = run_backup(env)
    assert third.generation == 3
    assert third.uploaded_objects == 2  # changed + new
    latest = env["index"].latest_snapshot()
    assert latest is not None
    view = {entry.path: entry.version for entry in env["index"].view_entries(latest.snapshot_id)}
    assert b"/sp ace.txt" not in view
    assert view[b"/new.txt"].content_id is not None

    target2 = env["tmp"] / "restore3"
    report2 = RestoreExecutor(
        index=env["index"],
        storage=env["storage"],
        repository_key=env["repo_key"],
        target_root=target2,
    ).restore(latest.snapshot_id)
    assert report2.failures == ()
    assert (target2 / "a.txt").read_bytes() == b"alpha-changed"
    assert (target2 / "new.txt").read_bytes() == b"new"
    assert not (target2 / "sp ace.txt").exists()


def test_restore_symlink_without_data_object(tmp_path):
    from app.database.index import EntryVersion, IndexStore, SnapshotRecord
    from app.database.manager import Database
    from app.restore.engine import RestoreExecutor

    db = Database(tmp_path / "symlink-index.sqlite")
    db.ensure_schema()
    index = IndexStore(db, "symlink")
    index.initialize(source_dataset_guid="g")
    path = index.get_or_create_path(b"/link")
    index.insert_entry_versions([
        EntryVersion(
            entry_version_id="v-link",
            path_id=path,
            entry_type="SYMLINK",
            link_target=b"../target",
            mode=0o777,
            uid=0,
            gid=0,
            mtime_ns=1,
        )
    ])
    index.insert_snapshot(
        SnapshotRecord(
            snapshot_id="s1",
            commit_order=1,
            source_snapshot_guid="g",
            source_created_at_ns=1,
            parent_snapshot_id=None,
            snapshot_type="BASE",
        ),
        [(b"/link", "UPSERT", "v-link")],
    )
    target = tmp_path / "restore-link"
    report = RestoreExecutor(
        index=index,
        storage=None,
        repository_key=None,
        target_root=target,
    ).restore("s1")
    assert report.failures == ()
    link = target / "link"
    assert link.is_symlink()
    assert os.readlink(link) == "../target"


def test_backup_uploads_queued_scheduled_snapshot(env):
    adapter = env["adapter"]
    ledger = env["ledger"]
    settings = env["settings"]
    adapter.runner.set_live_tree("tank/data", {b"old.bin": b"old snapshot content"})
    task_id = "queuedround1"
    snapshot = adapter.create_and_hold(
        snapshot_name(settings.zfs.snapshot_prefix, task_id)
    )
    ledger.create_task(
        TaskRecord(
            task_id=task_id,
            task_type="BACKUP",
            phase="QUEUED",
            status=TaskStatus.QUEUED,
            source_snapshot_guid=snapshot.guid,
            started_at_ns=1,
        )
    )
    # Data changes after the scheduled snapshot: the queued round must upload
    # the pinned snapshot, not the newer live tree.
    adapter.runner.set_live_tree("tank/data", {b"new.bin": b"new live content"})
    outcome = run_backup(env)
    assert outcome.task_id == task_id
    assert outcome.files == 1
    task = ledger.get_task(task_id)
    assert task.status == TaskStatus.COMPLETED
    latest = env["index"].latest_snapshot()
    assert latest is not None and latest.source_snapshot_guid == snapshot.guid
    paths = {entry.path for entry in env["index"].view_entries(latest.snapshot_id)}
    assert b"/old.bin" in paths
    assert b"/new.bin" not in paths


def test_backup_resumes_checkpoint_after_interruption(env):
    adapter = env["adapter"]
    ledger = env["ledger"]
    settings = env["settings"]
    sizes = {b"a.bin": 100, b"b.bin": 100, b"c.bin": 100}
    adapter.runner.set_live_tree(
        "tank/data",
        {name: bytes([65 + index]) * size for index, (name, size) in enumerate(sizes.items())},
    )
    block_max = BLOCK_HEADER_SIZE + _cipher_size(100, settings)
    ledger.set_config("pack_small_files_enabled", True)
    ledger.set_config("split_enabled", False)
    ledger.set_config("logical_block_max_bytes", block_max)
    ledger.set_config("small_file_max_bytes", _cipher_size(100, settings))
    ledger.set_config("split_jitter_ratio", 0.0)
    ledger.set_config("pack_jitter_ratio", 0.0)

    raised = {"count": 0}

    def interrupt_after_first_object(point):
        if point == "after_upload_object" and raised["count"] == 0:
            raised["count"] += 1
            raise KeyboardInterrupt

    first = BackupExecutor(
        repo_id="backuprepo",
        dataset="tank/data",
        source_subdir="",
        database=env["db"],
        index=env["index"],
        ledger=ledger,
        layout=env["layout"],
        storage=env["storage"],
        zfs=adapter,
        settings=settings,
        repo_key=env["repo_key"],
        work_dir=env["tmp"] / "work-resume-1",
        fault_hook=interrupt_after_first_object,
    )
    with pytest.raises(KeyboardInterrupt):
        first.run()
    task = ledger.list_tasks(limit=1)[0]
    assert task.status == "ABANDONED"
    assert task.temporary_index_path
    assert Path(task.temporary_index_path).is_file()
    assert env["index"].latest_snapshot() is None

    messages: list[str] = []

    def progress(phase, done, total, message, *, metrics=None):
        messages.append(message)

    second = BackupExecutor(
        repo_id="backuprepo",
        dataset="tank/data",
        source_subdir="",
        database=env["db"],
        index=env["index"],
        ledger=ledger,
        layout=env["layout"],
        storage=env["storage"],
        zfs=adapter,
        settings=settings,
        repo_key=env["repo_key"],
        work_dir=env["tmp"] / "work-resume-2",
        progress=progress,
    ).run()
    assert second.task_id == task.task_id
    assert any("scan checkpoint complete" in message for message in messages)
    assert second.generation == 1
    assert second.files == 3
    assert second.scan.entries == 3
    assert 1 <= second.uploaded_objects < 3
    assert ledger.list_tasks(limit=1)[0].temporary_index_path is None


def test_backup_crash_after_catalog_recovers_and_next_backup_continues(env):
    adapter = env["adapter"]
    adapter.runner.set_live_tree("tank/data", _live_tree(env))
    first = run_backup(env)
    assert first.generation == 1
    # Change content, then simulate a crash after the new catalog is published
    # but before the local index switch.
    tree = _live_tree(env)
    tree[b"a.txt"] = b"changed-after-crash"
    adapter.runner.set_live_tree("tank/data", tree)

    def hook(point):
        if point == "after_catalog_published":
            raise RuntimeError("simulated power loss")

    crashed = BackupExecutor(
        repo_id="backuprepo",
        dataset="tank/data",
        source_subdir="",
        database=env["db"],
        index=env["index"],
        ledger=env["ledger"],
        layout=env["layout"],
        storage=env["storage"],
        zfs=adapter,
        settings=env["settings"],
        repo_key=env["repo_key"],
        work_dir=env["tmp"] / "work",
        fault_hook=hook,
    )
    with pytest.raises(RuntimeError, match="power loss"):
        crashed.run()
    assert env["index"].meta().generation == 1
    # Startup recovery installs the published SQLite copy, then a new backup
    # proceeds as generation 3 without losing generation 2.
    outcome = run_backup(env)
    assert outcome.generation == 3
    latest = env["index"].latest_snapshot()
    assert latest is not None
    view = {entry.path: entry.version for entry in env["index"].view_entries(latest.snapshot_id)}
    assert b"/a.txt" in view


def test_backup_honours_retention_limit(env):
    from app.snapshot.remote import RemoteSnapshotService

    adapter = env["adapter"]
    adapter.runner.set_live_tree("tank/data", _live_tree(env))
    env["settings"] = replace(
        env["settings"],
        retention=replace(env["settings"].retention, max_remote_snapshots=1),
    )
    first = run_backup(env)
    second = run_backup(env)
    assert second.generation > first.generation
    service = RemoteSnapshotService(
        repo_id="backuprepo",
        storage=env["storage"],
        ledger=env["ledger"],
        index=env["index"],
        layout=env["layout"],
        work_dir=env["tmp"] / "retention-work",
        retention=env["settings"].retention,
        codec=CatalogCodec(env["repo_key"]),
    )
    assert len(service.list_recovery_points()) == 1


def _cipher_size(plaintext_size, settings):
    chunk = min(settings.resources.buffer_bytes, 16 * 1024 * 1024)
    return ciphertext_size(
        plaintext_size, chunk, HEADER_FIXED_SIZE + WRAPPED_DEK_SIZE
    )


def _content_for_path(index, snapshot_id, path):
    view = {entry.path: entry.version for entry in index.view_entries(snapshot_id)}
    return view[path].content_id


def test_pack_small_files_exact_block_boundary(env):
    adapter = env["adapter"]
    index = env["index"]
    ledger = env["ledger"]
    settings = env["settings"]
    sizes = {b"a.bin": 10, b"b.bin": 20, b"c.bin": 5}
    tree = {name: bytes([65 + number]) * size for number, (name, size) in enumerate(sizes.items())}
    adapter.runner.set_live_tree("tank/data", tree)
    block_max = (
        BLOCK_HEADER_SIZE
        + _cipher_size(sizes[b"a.bin"], settings)
        + _cipher_size(sizes[b"b.bin"], settings)
    )
    small_max = max(_cipher_size(size, settings) for size in sizes.values())
    ledger.set_config("pack_small_files_enabled", True)
    ledger.set_config("split_enabled", False)
    ledger.set_config("logical_block_max_bytes", block_max)
    ledger.set_config("split_jitter_ratio", 0.0)
    ledger.set_config("pack_jitter_ratio", 0.0)
    ledger.set_config("small_file_max_bytes", small_max)
    run_backup(env)
    snapshot = index.latest_snapshot()
    objects = [item for item in index.list_objects() if item.object_kind == "DATA"]
    # a+b fill the first block exactly; c is sealed in the tail block.
    assert len(objects) == 2
    assert sorted(item.ciphertext_size for item in objects) == [
        BLOCK_HEADER_SIZE + _cipher_size(sizes[b"c.bin"], settings),
        block_max,
    ]
    segments_a = index.segments_for_content(_content_for_path(index, snapshot.snapshot_id, b"/a.bin"))
    segments_b = index.segments_for_content(_content_for_path(index, snapshot.snapshot_id, b"/b.bin"))
    segments_c = index.segments_for_content(_content_for_path(index, snapshot.snapshot_id, b"/c.bin"))
    assert len(segments_a) == 1 and len(segments_b) == 1 and len(segments_c) == 1
    assert segments_a[0].object_id == segments_b[0].object_id
    assert segments_c[0].object_id != segments_a[0].object_id
    offsets = sorted([segments_a[0].object_offset, segments_b[0].object_offset])
    assert offsets[0] == BLOCK_HEADER_SIZE
    assert offsets[1] == BLOCK_HEADER_SIZE + _cipher_size(sizes[b"a.bin"], settings)
    target = env["tmp"] / "pack-restore"
    report = RestoreExecutor(
        index=index,
        storage=env["storage"],
        repository_key=env["repo_key"],
        target_root=target,
    ).restore(snapshot.snapshot_id)
    assert report.failures == ()
    for name, data in tree.items():
        assert (target / os.fsdecode(name)).read_bytes() == data


def test_split_large_file_across_logical_blocks(env):
    adapter = env["adapter"]
    index = env["index"]
    ledger = env["ledger"]
    data = os.urandom(20_000)
    adapter.runner.set_live_tree("tank/data", {b"large.bin": data})
    block_max = BLOCK_HEADER_SIZE + 4096
    ledger.set_config("split_enabled", True)
    ledger.set_config("pack_small_files_enabled", False)
    ledger.set_config("logical_block_max_bytes", block_max)
    ledger.set_config("split_jitter_ratio", 0.0)
    ledger.set_config("pack_jitter_ratio", 0.0)
    run_backup(env)
    snapshot = index.latest_snapshot()
    content_id = _content_for_path(index, snapshot.snapshot_id, b"/large.bin")
    segments = index.segments_for_content(content_id)
    assert len(segments) > 1
    assert all(segment.segment_length <= block_max - BLOCK_HEADER_SIZE for segment in segments)
    assert [segment.file_cipher_offset for segment in segments] == sorted(
        segment.file_cipher_offset for segment in segments
    )
    object_ids = {segment.object_id for segment in segments}
    assert len(object_ids) == len(segments)
    for object_id in object_ids:
        assert index.get_object(object_id).ciphertext_size <= block_max
    target = env["tmp"] / "split-restore"
    report = RestoreExecutor(
        index=index,
        storage=env["storage"],
        repository_key=env["repo_key"],
        target_root=target,
    ).restore(snapshot.snapshot_id)
    assert report.failures == ()
    assert (target / "large.bin").read_bytes() == data
    assert not [item for item in target.rglob("*") if ".restore-" in item.name]


def test_packed_object_retained_while_any_member_referenced(env):
    adapter = env["adapter"]
    ledger = env["ledger"]
    settings = env["settings"]
    adapter.runner.set_live_tree(
        "tank/data", {b"keep.bin": b"K" * 10, b"drop.bin": b"D" * 10}
    )
    block_max = (
        BLOCK_HEADER_SIZE
        + _cipher_size(10, settings) * 2
    )
    ledger.set_config("pack_small_files_enabled", True)
    ledger.set_config("split_enabled", False)
    ledger.set_config("logical_block_max_bytes", block_max)
    ledger.set_config("split_jitter_ratio", 0.0)
    ledger.set_config("pack_jitter_ratio", 0.0)
    ledger.set_config("small_file_max_bytes", _cipher_size(10, settings))
    run_backup(env)
    packed = [
        item for item in env["index"].list_objects()
        if item.object_kind == "DATA"
    ]
    assert len(packed) == 1
    packed_remote_id = packed[0].remote_file_id
    # Remove one member. The other member still references the same packed
    # object, so GC must keep the whole object.
    adapter.runner.set_live_tree("tank/data", {b"keep.bin": b"K" * 10})
    run_backup(env)
    from app.snapshot.remote import RemoteSnapshotService
    service = RemoteSnapshotService(
        repo_id="backuprepo",
        storage=env["storage"],
        ledger=ledger,
        index=env["index"],
        layout=env["layout"],
        work_dir=env["tmp"] / "pack-gc-work",
        retention=RetentionSettings(
            rollback_window_seconds=0,
            gc_isolation_seconds=0,
            delete_confirm_interval_seconds=0,
            delete_confirm_budget_seconds=5,
        ),
        codec=CatalogCodec(env["repo_key"]),
    )
    service.set_max_remote_snapshots(1)
    for _ in range(3):
        report = service.collect_garbage()
        assert report.ok
    assert env["client"].folder_info(packed_remote_id).file_id == packed_remote_id


def test_periodic_full_hash_forces_scan(env):
    from app.utils.time import utc_now_ns

    adapter = env["adapter"]
    adapter.runner.set_live_tree("tank/data", _live_tree(env))
    run_backup(env)
    env["ledger"].set_config(
        "last_full_hash_ns", utc_now_ns() - 31 * 86400 * 1_000_000_000
    )
    # full_hash_interval_days defaults to 30 in BackupExecutor.
    second = run_backup(env)
    assert second.files == 4
    assert second.uploaded_objects == 0
    assert second.reused_contents >= 3


def test_missing_remote_object_is_reuploaded_as_new_current_version(env):
    adapter = env["adapter"]
    index = env["index"]
    adapter.runner.set_live_tree("tank/data", _live_tree(env))
    first = run_backup(env)
    assert first.uploaded_objects == 3
    snapshot = index.latest_snapshot()
    old_content_id = _content_for_path(index, snapshot.snapshot_id, b"/a.txt")
    old_segment = index.segments_for_content(old_content_id)[0]
    old_object = index.get_object(old_segment.object_id)
    env["client"].delete_files(old_object.remote_parent_id, [old_object.remote_file_id])
    from app.snapshot.remote import RemoteSnapshotService
    service = RemoteSnapshotService(
        repo_id="backuprepo", storage=env["storage"], ledger=env["ledger"],
        index=index, layout=env["layout"], work_dir=env["tmp"] / "repair-work",
        retention=env["settings"].retention, codec=CatalogCodec(env["repo_key"]),
    )
    integrity = service.scan_integrity()
    assert old_object.object_id in integrity["missing"]
    second = run_backup(env)
    assert second.uploaded_objects >= 1
    latest = index.latest_snapshot()
    new_content_id = _content_for_path(index, latest.snapshot_id, b"/a.txt")
    assert new_content_id != old_content_id
    new_segment = index.segments_for_content(new_content_id)[0]
    new_object = index.get_object(new_segment.object_id)
    assert env["client"].folder_info(new_object.remote_file_id).file_id == new_object.remote_file_id
